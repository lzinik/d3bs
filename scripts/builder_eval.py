#!/usr/bin/env python3
"""Builder eval harness (PR 5.4 / plan §3 item 8).

Runs `BuilderService.generate()` — the exact code path `POST
/builder/generate` uses — against a fixed set of natural-language prompts
(`tests/eval/builder_prompts.yaml`), scores the resulting workflow
document against per-prompt property assertions, and reports a
model-agnostic score. Model-agnostic by construction: it drives the
generic OpenAI-compatible driver (`d3bs.workflow_runtime.build_stage_runner`
over `DevflowConfig(llm=LLMConfig(provider="openai-compatible", ...))`),
the same seam Ollama, vLLM, and any hosted OpenAI-compatible endpoint go
through — nothing here is Anthropic-specific.

This is IN-PROCESS: it never starts `d3bs web` / `d3bs serve`. The
BuilderContext it grounds generation on is built from the same real
catalogs `api/builder.py`'s `_context_for` uses in non-serve mode
(builtin agents + registered builtin actions + bundled few-shot
templates) — this script intentionally does not import `d3bs.api.builder`
itself (that module pulls in FastAPI) or `d3bs.hosted` (vendor-neutrality:
this is a `tests/unit`-adjacent tool and must stay import-clean the same
way `tests/unit/test_workflow_import_clean.py` polices the test suite).

Usage:
    uv run python scripts/builder_eval.py \\
        --base-url http://127.0.0.1:11434/v1 --api-key ollama \\
        --model qwen2.5:3b \\
        --baseline tests/eval/baselines/qwen2.5-3b.json \\
        --fail-under-baseline --out report.json

    # Run only a subset of tests/eval/builder_prompts.yaml:
    uv run python scripts/builder_eval.py --model qwen2.5:3b \\
        --only fanout_notify_and_link,context_rag_search

Exit codes: 0 = ran fine (and, with --fail-under-baseline, score >= floor);
1 = ran fine but score < baseline floor (--fail-under-baseline only);
2 = the harness itself failed (bad prompts file, model unreachable, ...).
"""

from __future__ import annotations

import argparse
import asyncio
import json
import re
import subprocess
import sys
import time
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import yaml

REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_PROMPTS = REPO_ROOT / "tests" / "eval" / "builder_prompts.yaml"

#: The `expects` keys this harness understands. `terminal_reachable` and
#: `no_env_or_secret_refs` are invariants checked on EVERY prompt whether
#: or not they're listed — they're accepted here only so a prompt file can
#: state them explicitly without tripping the "unknown key" guard.
KNOWN_EXPECTS_KEYS = frozenset(
    {
        "trigger_type",
        "node_kinds_include",
        "actions_include",
        "agents_include",
        "has_cycle",
        "max_nodes",
        "terminal_reachable",
        "no_env_or_secret_refs",
        "min_repair_success",
    }
)

TERMINAL_SENTINELS = frozenset({"done", "failed", "escalated"})


# ---------------------------------------------------------------------------
#  Prompt loading
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class EvalPrompt:
    id: str
    prompt: str
    expects: dict[str, Any] = field(default_factory=dict)


class PromptsFileError(ValueError):
    """The prompts YAML is malformed or references an unknown `expects` key."""


def load_prompts(path: Path) -> list[EvalPrompt]:
    raw = yaml.safe_load(path.read_text(encoding="utf-8"))
    if not isinstance(raw, dict) or not isinstance(raw.get("prompts"), list):
        raise PromptsFileError(f"{path}: expected a top-level 'prompts' list")
    out: list[EvalPrompt] = []
    seen_ids: set[str] = set()
    for i, entry in enumerate(raw["prompts"]):
        if not isinstance(entry, dict):
            raise PromptsFileError(f"{path}: prompts[{i}] is not a mapping")
        pid = entry.get("id")
        text = entry.get("prompt")
        if not isinstance(pid, str) or not pid:
            raise PromptsFileError(f"{path}: prompts[{i}] missing string 'id'")
        if pid in seen_ids:
            raise PromptsFileError(f"{path}: duplicate prompt id {pid!r}")
        seen_ids.add(pid)
        if not isinstance(text, str) or not text.strip():
            raise PromptsFileError(f"{path}: prompt {pid!r} missing string 'prompt'")
        expects = entry.get("expects") or {}
        if not isinstance(expects, dict):
            raise PromptsFileError(f"{path}: prompt {pid!r} 'expects' must be a mapping")
        unknown = set(expects) - KNOWN_EXPECTS_KEYS
        if unknown:
            raise PromptsFileError(
                f"{path}: prompt {pid!r} has unknown expects key(s) {sorted(unknown)}; "
                f"known keys: {sorted(KNOWN_EXPECTS_KEYS)}"
            )
        out.append(EvalPrompt(id=pid, prompt=text.strip(), expects=dict(expects)))
    if not out:
        raise PromptsFileError(f"{path}: no prompts found")
    return out


def select_prompts(prompts: list[EvalPrompt], only: str | None) -> list[EvalPrompt]:
    """Filter `prompts` down to the ids named in `only`, preserving the
    prompts-file order. `only` may be None or a comma-separated list of
    prompt ids; blank/whitespace-only ids are dropped. An `only` that is
    None, empty, or reduces to no ids after filtering is treated as "no
    filter" (all prompts run, unchanged order)."""
    if not only:
        return prompts
    requested = {piece.strip() for piece in only.split(",") if piece.strip()}
    if not requested:
        return prompts
    known_ids = {p.id for p in prompts}
    unknown = requested - known_ids
    if unknown:
        raise PromptsFileError(
            f"--only names unknown prompt id(s) {sorted(unknown)}; known ids: {sorted(known_ids)}"
        )
    return [p for p in prompts if p.id in requested]


# ---------------------------------------------------------------------------
#  Property evaluation (operates on the raw compiled doc dict — the same
#  shape `BuilderService.generate()` returns as `result["doc"]`, valid or
#  not — so a prompt that never reaches `ok: true` still gets scored on
#  the structural properties its best-effort document satisfies).
# ---------------------------------------------------------------------------


def _walk_strings(value: Any) -> list[str]:
    if isinstance(value, str):
        return [value]
    if isinstance(value, dict):
        return [s for v in value.values() for s in _walk_strings(v)]
    if isinstance(value, list):
        return [s for v in value for s in _walk_strings(v)]
    return []


def _nodes(doc: dict[str, Any]) -> list[dict[str, Any]]:
    nodes = doc.get("nodes")
    return [n for n in nodes if isinstance(n, dict)] if isinstance(nodes, list) else []


def _edges(doc: dict[str, Any]) -> list[dict[str, Any]]:
    edges = doc.get("edges")
    return [e for e in edges if isinstance(e, dict)] if isinstance(edges, list) else []


def _node_ids(doc: dict[str, Any]) -> set[str]:
    return {n["id"] for n in _nodes(doc) if isinstance(n.get("id"), str)}


def _adjacency(doc: dict[str, Any]) -> dict[str, list[str]]:
    adj: dict[str, list[str]] = {}
    for e in _edges(doc):
        src, dst = e.get("from"), e.get("to")
        if isinstance(src, str) and isinstance(dst, str):
            adj.setdefault(src, []).append(dst)
    return adj


def prop_trigger_type(doc: dict[str, Any], expected: Any) -> bool:
    trigger = doc.get("trigger")
    return isinstance(trigger, dict) and trigger.get("type") == expected


def prop_node_kinds_include(doc: dict[str, Any], expected: Any) -> bool:
    if not isinstance(expected, list):
        return False
    present = {n.get("type") for n in _nodes(doc)}
    return set(expected).issubset(present)


def prop_actions_include(doc: dict[str, Any], expected: Any) -> bool:
    if not isinstance(expected, list):
        return False
    present = {n.get("action") for n in _nodes(doc) if n.get("type") == "action"}
    return set(expected).issubset(present)


def prop_agents_include(doc: dict[str, Any], expected: Any) -> bool:
    if not isinstance(expected, list):
        return False
    present = {n.get("agent") for n in _nodes(doc) if n.get("type") == "agent"}
    return set(expected).issubset(present)


def prop_has_cycle(doc: dict[str, Any], expected: Any) -> bool:
    node_ids = _node_ids(doc)
    adj = _adjacency(doc)
    WHITE, GRAY, BLACK = 0, 1, 2
    color: dict[str, int] = dict.fromkeys(node_ids, WHITE)

    def dfs(u: str) -> bool:
        color[u] = GRAY
        for v in adj.get(u, []):
            if v not in node_ids:  # terminal sentinel or dangling ref
                continue
            if color[v] == GRAY:
                return True
            if color[v] == WHITE and dfs(v):
                return True
        color[u] = BLACK
        return False

    found = any(color[n] == WHITE and dfs(n) for n in node_ids)
    return found == bool(expected)


def prop_max_nodes(doc: dict[str, Any], expected: Any) -> bool:
    if not isinstance(expected, int):
        return False
    return len(_nodes(doc)) <= expected


def prop_terminal_reachable(doc: dict[str, Any], _expected: Any = True) -> bool:
    node_ids = _node_ids(doc)
    if not node_ids:
        return False
    adj = _adjacency(doc)

    def can_reach(start: str, visited: set[str]) -> bool:
        if start in TERMINAL_SENTINELS:
            return True
        if start in visited or start not in node_ids:
            return False
        visited.add(start)
        return any(can_reach(nxt, visited) for nxt in adj.get(start, []))

    return all(can_reach(n, set()) for n in node_ids)


_ENV_OR_SECRET_RE = re.compile(r"\$\{[^}]*\}")


def prop_no_env_or_secret_refs(doc: dict[str, Any], _expected: Any = True) -> bool:
    return not any(_ENV_OR_SECRET_RE.search(s) for s in _walk_strings(doc))


_PROPERTY_EVALUATORS = {
    "trigger_type": prop_trigger_type,
    "node_kinds_include": prop_node_kinds_include,
    "actions_include": prop_actions_include,
    "agents_include": prop_agents_include,
    "has_cycle": prop_has_cycle,
    "max_nodes": prop_max_nodes,
}


def evaluate_properties(
    doc: dict[str, Any], expects: dict[str, Any], *, ok: bool
) -> dict[str, bool]:
    """Every property this prompt is scored on: the explicit `expects`
    keys plus the two invariants, which are ALWAYS checked."""
    results: dict[str, bool] = {}
    for key, value in expects.items():
        if key in ("terminal_reachable", "no_env_or_secret_refs", "min_repair_success"):
            continue  # handled below / by the caller
        evaluator = _PROPERTY_EVALUATORS[key]
        results[key] = evaluator(doc, value)
    results["terminal_reachable"] = prop_terminal_reachable(doc)
    results["no_env_or_secret_refs"] = prop_no_env_or_secret_refs(doc)
    if "min_repair_success" in expects:
        results["min_repair_success"] = ok == bool(expects["min_repair_success"])
    return results


# ---------------------------------------------------------------------------
#  BuilderContext from the real catalogs (mirrors api/builder.py's
#  `_context_for` for non-serve mode, minus the FastAPI Request / stored
#  custom-agent lookup this standalone script has no store for).
# ---------------------------------------------------------------------------


def build_real_context() -> Any:
    from d3bs.agents import BUILTIN_AGENTS
    from d3bs.core.builder import BuilderContext
    from d3bs.core.workflow.actions import ActionRegistry
    from d3bs.core.workflow.builtin_actions import register_builtin_actions
    from d3bs.workflows import list_templates

    agents = [
        {
            "name": name,
            "description": b["description"],
            "parameters": list(b["parameters"]),
            "tools": list(b["tools"]),
        }
        for name, b in BUILTIN_AGENTS.items()
    ]
    registry = ActionRegistry()
    register_builtin_actions(registry)
    actions = [
        {
            "name": n,
            "description": registry.get(n).description,
            "idempotent": registry.get(n).idempotent,
        }
        for n in registry.names()
    ]
    # Same few-shot selection api/builder.py uses.
    fewshot_names = ("pr_triage_hook", "ci_watch_diagnose")
    templates = [
        (t["name"], t["yaml"]) for t in list_templates() if t["name"] in fewshot_names
    ]
    return BuilderContext(agents=agents, actions=actions, templates=templates)


# ---------------------------------------------------------------------------
#  Attempt / prompt result shapes
# ---------------------------------------------------------------------------


@dataclass
class AttemptResult:
    ok: bool
    passed: bool
    repair_rounds: int | None
    latency_ms: int
    token_usage: dict[str, Any]
    errors: list[str]
    properties: dict[str, bool]
    harness_error: str | None = None


@dataclass
class PromptResult:
    id: str
    prompt: str
    pass_fraction: float
    attempts: list[AttemptResult]


def _score_attempt(
    result: dict[str, Any] | None, expects: dict[str, Any], *, harness_error: str | None
) -> AttemptResult:
    if harness_error is not None or result is None:
        return AttemptResult(
            ok=False,
            passed=False,
            repair_rounds=None,
            latency_ms=0,
            token_usage={},
            errors=[],
            properties={},
            harness_error=harness_error,
        )
    doc = result.get("doc") or {}
    ok = bool(result.get("ok"))
    properties = evaluate_properties(doc, expects, ok=ok)
    passed = all(properties.values())
    return AttemptResult(
        ok=ok,
        passed=passed,
        repair_rounds=result.get("repair_rounds"),
        latency_ms=0,  # filled by the caller (measured around the call)
        token_usage=result.get("token_usage") or {},
        errors=list(result.get("errors") or []),
        properties=properties,
    )


# ---------------------------------------------------------------------------
#  Driving the real BuilderService
# ---------------------------------------------------------------------------


async def _run_one_attempt(
    service: Any, eval_prompt: EvalPrompt, *, timeout_seconds: float
) -> AttemptResult:
    from d3bs.core.builder import BuilderError

    t0 = time.monotonic()
    try:
        result = await asyncio.wait_for(
            service.generate(eval_prompt.prompt, None), timeout=timeout_seconds
        )
    except TimeoutError:
        latency_ms = int((time.monotonic() - t0) * 1000)
        attempt = _score_attempt(
            None, eval_prompt.expects, harness_error=f"timed out after {timeout_seconds}s"
        )
        attempt.latency_ms = latency_ms
        return attempt
    except BuilderError as exc:
        latency_ms = int((time.monotonic() - t0) * 1000)
        attempt = _score_attempt(None, eval_prompt.expects, harness_error=str(exc))
        attempt.latency_ms = latency_ms
        return attempt
    latency_ms = int((time.monotonic() - t0) * 1000)
    attempt = _score_attempt(result, eval_prompt.expects, harness_error=None)
    attempt.latency_ms = latency_ms
    return attempt


async def run_eval(
    prompts: list[EvalPrompt],
    *,
    base_url: str,
    api_key: str,
    model: str,
    repeat: int,
    max_concurrency: int,
    timeout_seconds: float,
    context: Any | None = None,
    stage_runner: Any | None = None,
) -> list[PromptResult]:
    """Drive `BuilderService.generate()` for every prompt × repeat.

    `context`/`stage_runner` are test seams: pass both to run against a
    `ScriptedBuilderRunner` (or any fake) with no network involved. When
    omitted, builds the real generic-driver stage runner against
    `base_url`/`api_key`/`model` and the real catalogs.
    """
    from d3bs.core.builder import BuilderService

    if stage_runner is None:
        from d3bs.core.config import DevflowConfig, LLMConfig
        from d3bs.workflow_runtime import build_stage_runner

        config = DevflowConfig(
            llm=LLMConfig(
                provider="openai-compatible", model=model, base_url=base_url, api_key=api_key
            )
        )
        stage_runner = build_stage_runner(config)

    ctx = context if context is not None else build_real_context()

    async def context_provider() -> Any:
        return ctx

    service = BuilderService(stage_runner, context_provider)
    semaphore = asyncio.Semaphore(max_concurrency)

    async def bound_attempt(eval_prompt: EvalPrompt) -> AttemptResult:
        async with semaphore:
            return await _run_one_attempt(service, eval_prompt, timeout_seconds=timeout_seconds)

    tasks: dict[str, list[asyncio.Task[AttemptResult]]] = {
        p.id: [asyncio.ensure_future(bound_attempt(p)) for _ in range(repeat)] for p in prompts
    }
    out: list[PromptResult] = []
    for eval_prompt in prompts:
        attempts = await asyncio.gather(*tasks[eval_prompt.id])
        passed_count = sum(1 for a in attempts if a.passed)
        out.append(
            PromptResult(
                id=eval_prompt.id,
                prompt=eval_prompt.prompt,
                pass_fraction=passed_count / len(attempts) if attempts else 0.0,
                attempts=list(attempts),
            )
        )
    return out


def compute_score(results: list[PromptResult]) -> float:
    """Mean per-prompt pass fraction. With `--repeat 1` (the default) this
    reduces exactly to "passing prompts / total prompts"; with `--repeat
    N>1` each prompt contributes the fraction of its N attempts that
    passed, so a flaky prompt costs partial credit instead of an
    arbitrary all-or-nothing call."""
    if not results:
        return 0.0
    return sum(r.pass_fraction for r in results) / len(results)


# ---------------------------------------------------------------------------
#  Reporting
# ---------------------------------------------------------------------------


def _git_sha() -> str | None:
    try:
        out = subprocess.run(
            ["git", "rev-parse", "HEAD"],
            cwd=REPO_ROOT,
            capture_output=True,
            text=True,
            timeout=5,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    return out.stdout.strip() if out.returncode == 0 else None


def build_report(
    results: list[PromptResult], *, model: str, started_at: str
) -> dict[str, Any]:
    return {
        "model": model,
        "score": compute_score(results),
        "started_at": started_at,
        "git_sha": _git_sha(),
        "prompts": [
            {
                "id": r.id,
                "pass_fraction": r.pass_fraction,
                "attempts": [
                    {
                        "ok": a.ok,
                        "passed": a.passed,
                        "repair_rounds": a.repair_rounds,
                        "latency_ms": a.latency_ms,
                        "token_usage": a.token_usage,
                        "errors": a.errors[:5],
                        "properties": a.properties,
                        "harness_error": a.harness_error,
                    }
                    for a in r.attempts
                ],
            }
            for r in results
        ],
    }


def print_table(results: list[PromptResult]) -> None:
    print("| prompt | pass | repair rounds | latency (ms) | tokens in/out |")
    print("|---|---|---|---|---|")
    for r in results:
        first = r.attempts[0] if r.attempts else None
        pass_str = f"{r.pass_fraction:.2f}" if len(r.attempts) > 1 else (
            "yes" if r.pass_fraction == 1.0 else "no"
        )
        rounds = first.repair_rounds if first else "-"
        latency = first.latency_ms if first else "-"
        usage = first.token_usage if first else {}
        tok = f"{usage.get('input_tokens', 0)}/{usage.get('output_tokens', 0)}"
        print(f"| {r.id} | {pass_str} | {rounds} | {latency} | {tok} |")
    print()
    print(f"score: {compute_score(results):.3f} ({len(results)} prompts)")


# ---------------------------------------------------------------------------
#  Baseline
# ---------------------------------------------------------------------------


def load_baseline(path: Path) -> dict[str, Any]:
    return json.loads(path.read_text(encoding="utf-8"))


class BaselineError(ValueError):
    """The baseline file is missing, malformed, or has no numeric floor."""


def check_baseline(score: float, baseline: dict[str, Any]) -> bool:
    """True when `score` meets or exceeds the baseline's `floor`.

    Raises `BaselineError` when the baseline doesn't carry a numeric
    `floor` — a malformed baseline file should never be silently treated
    as "always passes"."""
    floor = baseline.get("floor")
    if not isinstance(floor, (int, float)):
        raise BaselineError(f"baseline has no numeric 'floor' (got {floor!r})")
    return score >= floor


# ---------------------------------------------------------------------------
#  CLI
# ---------------------------------------------------------------------------


def _parse_args(argv: list[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base-url", default="http://127.0.0.1:11434/v1")
    parser.add_argument("--api-key", default="ollama")
    parser.add_argument("--model", required=True)
    parser.add_argument("--prompts", type=Path, default=DEFAULT_PROMPTS)
    parser.add_argument(
        "--only",
        default=None,
        help="comma-separated prompt ids to run (default: all prompts in --prompts)",
    )
    parser.add_argument("--out", type=Path, default=Path("report.json"))
    parser.add_argument("--repeat", type=int, default=1)
    parser.add_argument("--baseline", type=Path, default=None)
    parser.add_argument("--fail-under-baseline", action="store_true")
    parser.add_argument("--max-concurrency", type=int, default=2)
    parser.add_argument("--timeout-seconds", type=float, default=180.0)
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)

    try:
        prompts = load_prompts(args.prompts)
        prompts = select_prompts(prompts, args.only)
    except (PromptsFileError, OSError) as exc:
        print(f"builder_eval: failed to load prompts: {exc}", file=sys.stderr)
        return 2

    started_at = datetime.now(UTC).isoformat()
    try:
        results = asyncio.run(
            run_eval(
                prompts,
                base_url=args.base_url,
                api_key=args.api_key,
                model=args.model,
                repeat=args.repeat,
                max_concurrency=args.max_concurrency,
                timeout_seconds=args.timeout_seconds,
            )
        )
    except Exception as exc:  # noqa: BLE001 - harness error (unreachable model,
        # import error, ...) must exit 2 with a message, never a traceback.
        print(f"builder_eval: harness error: {exc}", file=sys.stderr)
        return 2

    report = build_report(results, model=args.model, started_at=started_at)
    args.out.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    print_table(results)
    print(f"report written to {args.out}")

    if args.baseline is not None and args.fail_under_baseline:
        try:
            baseline = load_baseline(args.baseline)
            meets_floor = check_baseline(report["score"], baseline)
        except (OSError, json.JSONDecodeError, BaselineError) as exc:
            print(f"builder_eval: failed to load baseline {args.baseline}: {exc}", file=sys.stderr)
            return 2
        if not meets_floor:
            print(
                f"builder_eval: score {report['score']:.3f} is below baseline "
                f"floor {baseline['floor']:.3f}",
                file=sys.stderr,
            )
            return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
