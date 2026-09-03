"""Phase 5 exit-criterion harness (June doc Iter-2, locally adapted).

Two isolated tenants run CONCURRENTLY across 1 `d3bs serve` + 2
`d3bs worker` processes on a scratch Postgres:

  C1  distinct projects: same workflow name per tenant, tenant-scoped
  C2  concurrent webhooks (signed per tenant; dedup + cross-tenant matrix)
  C3  credential isolation, proven by the access audit + recording fakes
  C4  per-tenant idempotency (queue) + locks (single resume wins)
  C5  API scoping + SSE through the LISTEN/NOTIFY relay
  C6  AI builder end-to-end: /api/builder/generate + /chat/stream drive
      the REAL per-tenant OpenAI-compatible driver against a scripted
      fake LLM endpoint (per-tenant sentinel keys asserted on the wire
      and in the serve:builder credential audit)

Adaptation (docs/hosted.md): synthetic HMAC-signed payloads + injected
recording provider fakes + a scripted fake LLM endpoint + the local
audit table stand in for real Jira/GitLab/LLM traffic and AWS Secrets
Manager access auditing.

A third tenant, ``kappa``, and a second, tuned pair of workers then pin
the Phase 0 (C3/H8/H9) fixes at the real-process level (Phase 2 exit
criteria):

  C3-lease  a webhook-triggered run whose agent node runs far longer
            than the queue lease still dispatches exactly once (the
            queue event is acked, with its run_id, before the run
            finishes — never re-claimed and re-driven as a duplicate)
  H8-kill   A->{B,C}, B fast, C slow; SIGKILL the worker driving C
            mid-flight — a replacement worker completes the run with D
            and E each executed exactly once
  H9-hb     pg_terminate_backend against one worker's connections for
            over 3 heartbeat intervals fail-stops it (non-zero exit);
            the run it held is reaped and finished by the other worker

Usage: D3BS_TEST_POSTGRES_DSN=postgresql://localhost/postgres \
       python scripts/phase5_exit.py [--skip-phase2]
"""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import itertools
import json
import os
import signal
import subprocess
import sys
import time
import uuid
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

import fake_llm  # sibling module (scripts/ is on sys.path for both entrypoints)
import httpx

#: Derived from this process's pid (not a fixed literal) so two
#: concurrent invocations of this harness — e.g. sibling worktree
#: agents, both cloned from the same script — don't race for the same
#: `d3bs serve` port and turn a real port conflict into a confusing
#: "serve never came up" timeout.
PORT = 20000 + (os.getpid() % 20000)
BASE = f"http://127.0.0.1:{PORT}"

# The harness's fake LLM/embeddings endpoints are plain-HTTP loopback servers.
# Since PR #56 (outbound URL policy) tenant-supplied base URLs are rejected unless
# the operator allows http:// and the loopback host explicitly; the serve/worker
# children inherit these from os.environ. Real deployments never set them.
os.environ.setdefault("D3BS_EGRESS_ALLOW_HTTP", "1")
os.environ.setdefault("D3BS_EGRESS_ALLOW_HOSTS", "127.0.0.1,localhost")

#: ``kappa`` is a third tenant used only by the Phase 2 durability
#: section below (C3/H8/H9) — kept off acme/globex so its extra
#: workflows/webhook bindings never touch the C1-C6 assertions above.
SECRETS = {
    "acme": "hook-acme-secret-0123456789",
    "globex": "hook-globex-secret-01234",
    "kappa": "hook-kappa-secret-0123456789",
}
SENTINELS = {
    "acme": "tok-acme-sentinel-0123456789",
    "globex": "tok-globex-sentinel-0123",
    "kappa": "tok-kappa-sentinel-0123456",
    #: The C3 participation-probe tenant (below) — registered here so
    #: the "fakes: every provider call used its tenant's sentinel
    #: token" check (which scans every recorded call, all tenants) sees
    #: a match for probe's calls too, instead of a spurious mismatch.
    "probe": "tok-probe-sentinel-0123456789",
}
#: Per-tenant llm.api_key sentinels the fake LLM must see (and no other).
LLM_KEYS = {
    "acme": "fake-acme-0123456789",
    "globex": "fake-globex-0123456789",
    "kappa": "fake-kappa-0123456789",
}

#: The IR the fake LLM records via `record_workflow_graph` — valid against the
#: serve process's REAL builtin catalogs (ci_failure_analyst / repo.check_mr).
BUILDER_IR: dict[str, Any] = {
    "name": "pr_watch",
    "description": "watch a PR and diagnose CI failures",
    "trigger_inputs": {"repo_path": "!required", "mr_id": "!required"},
    "nodes": [
        {
            "id": "check",
            "kind": "action",
            "action": "repo.check_mr",
            "params": {"repo_path": "$trigger.repo_path", "mr_id": "$trigger.mr_id"},
        },
        {
            "id": "diagnose",
            "kind": "agent",
            "agent": "ci_failure_analyst",
            "params": {
                "repo_path": "$trigger.repo_path",
                "mr_id": "$trigger.mr_id",
                "check": "$nodes.check.outputs.ci_status",
            },
        },
        {"id": "wait", "kind": "timer", "duration": "15m"},
    ],
    "edges": [
        {
            "from": "check",
            "to": "diagnose",
            "if": "$nodes.check.outputs.ci_status | default('') == 'failed'",
        },
        {"from": "check", "to": "done"},
        {"from": "check", "to": "wait"},
        {"from": "wait", "to": "check"},
    ],
}

#: One scripted copilot canvas edit for the chat/stream leg.
CHAT_ADD_NODE = ("add_node", {"id": "wait", "kind": "timer", "duration": "5m"})

#: The document the copilot edits (uses only builtin catalog names).
CHAT_DOC: dict[str, Any] = {
    "workflow": "wf",
    "description": "d",
    "trigger": {"type": "manual", "inputs": {"mr_id": "!required"}},
    "limits": {"max_node_executions": 20, "max_duration": "2h", "max_llm_calls": 5},
    "nodes": [
        {
            "id": "check",
            "type": "action",
            "action": "repo.check_mr",
            "with": {"mr_id": "$trigger.mr_id"},
        },
    ],
    "edges": [{"from": "check", "to": "done"}],
}

WF_YAML = """\
workflow: pr_triage
trigger:
  type: webhook
  provider: github
  events: ["pull_request.opened"]
  map:
    repo_path: $payload.repository.full_name
    mr_id: $payload.pull_request.number
  inputs:
    repo_path: "!required"
    mr_id: "!required"
nodes:
  - id: check
    type: action
    action: repo.check_mr
    with:
      repo_host: github.com
      repo_path: $trigger.repo_path
      mr_id: $trigger.mr_id
edges:
  - from: check
    to: done
limits:
  max_node_executions: 10
  max_duration: 1h
  max_llm_calls: 5
"""

WF_PARKY = """\
workflow: parky
nodes:
  - id: check
    type: action
    action: repo.check_mr
    with:
      repo_host: github.com
      repo_path: acme/web
      mr_id: "1"
  - id: nap
    type: timer
    duration: 45s
  - id: check2
    type: action
    action: repo.check_mr
    with:
      repo_host: github.com
      repo_path: acme/web
      mr_id: "1"
edges:
  - from: check
    to: nap
  - from: nap
    to: check2
  - from: check2
    to: done
limits:
  max_node_executions: 20
  max_duration: 1h
  max_llm_calls: 5
"""

#: Phase 2 (C3/H8/H9): a second, dedicated pair of workers. Tuned with
#: real margin, not just "shorter than the original pair's 10s/2s/2s":
#: on a heavily loaded shared box (many concurrent worktree-agent
#: sessions, load average into double digits observed while developing
#: this section) the OS can decline to schedule a whole worker PROCESS
#: for 10+ CONSECUTIVE seconds — not a slow query, an absence of any
#: CPU time at all, so `_heartbeat_forever`'s `asyncio.sleep`-paced
#: renewals simply never get a turn to run. A lease/grace pairing at or
#: near that observed worst case (confirmed by reproducing it: a
#: lease=10s/grace=2s pair let the SAME run legitimately get reaped and
#: re-driven by a second worker while the first was still mid-node,
#: with no SIGKILL involved — both workers logged a clean, independent
#: `workflow.complete` for it) just turns "the environment stalled this
#: process" into a false H8/H9 positive. This is sized with real
#: headroom over that observed worst case rather than exactly matching
#: it. The original 2 workers are stopped before these start (see the
#: Phase 2 section in `main`) so only these tracked processes can ever
#: own a `kappa` run — required for the owner_id -> pid -> Popen
#: mapping the H8/H9 checks rely on to target the SIGKILL / connection-
#: starvation.
PHASE2_LEASE_SECONDS = 20.0
PHASE2_HEARTBEAT_SECONDS = 3.0
PHASE2_GRACE_SECONDS = 3.0
#: The "in flight" window for all three checks below — long enough
#: that a webhook run driving through this node is provably still
#: running well past the queue lease (C3), and long enough that H8's
#: SIGKILL-decision (now a single DB round trip between "C started"
#: and `Popen.kill()`) reliably lands while C, not whatever runs after
#: it, is still executing. Deliberately NOT much longer than that: the
#: owning worker must keep renewing its OWN run lease throughout this
#: whole window (heartbeat_seconds apart) for H8/H9 to be testing the
#: property they mean to (a clean kill/outage, not an incidental lease
#: loss) — a needlessly long single await here just adds exposure to
#: the documented "residual double-driver window" (hosted/lease.py)
#: without making any check more meaningful.
PHASE2_DELAY_SECONDS = 25.0
#: Substring the fake LLM looks for (see fake_llm.FakeOpenAIServer) to
#: decide whether to sleep before answering — present in every phase2
#: node's `repo_path`, which the ci_failure_analyst prompt template
#: renders verbatim into the request body ("Repository: {{ repo_path
#: }}"). No product code involved: this is purely a fake_llm.py hook.
PHASE2_DELAY_MARKER = "phase2-slow-marker"
#: The short (wire) name of the `ci_failure_analyst` agent's one
#: recorder tool — see `core.tools.CI_DIAGNOSIS_TOOL_NAME` /
#: `core.toolcore.short_tool_name`; the openai-compatible driver
#: advertises/calls tools by this short form, not the MCP-prefixed one.
CI_DIAGNOSIS_TOOL = "record_ci_diagnosis"
CI_DIAGNOSIS_ARGS: dict[str, Any] = {
    "summary": (
        "Phase 2 exit-harness synthetic diagnosis: this CI signal is "
        "manufactured by scripts/phase5_exit.py's durability checks, "
        "not a real pipeline failure. No human action is needed."
    ),
    "likely_cause": "synthetic delay injected by the exit harness",
    "suggested_commands": [],
    "confidence": "low",
}

#: C3: webhook-triggered, one fast action then one deliberately slow
#: agent turn (via the marker above) — the delivery must be acked (and
#: the run's own lease must take over) long before this node returns.
WF_PHASE2_C3 = """\
workflow: phase2_c3_lease
trigger:
  type: webhook
  provider: github
  events: ["pull_request.opened"]
  map:
    repo_path: $payload.repository.full_name
    mr_id: $payload.pull_request.number
  inputs:
    repo_path: "!required"
    mr_id: "!required"
nodes:
  - id: check
    type: action
    action: repo.check_mr
    with:
      repo_host: github.com
      repo_path: $trigger.repo_path
      mr_id: $trigger.mr_id
  - id: diagnose
    type: agent
    agent: ci_failure_analyst
    inputs:
      repo_path: $trigger.repo_path
      mr_id: $trigger.mr_id
      check: $nodes.check.outputs
edges:
  - from: check
    to: diagnose
  - from: diagnose
    to: done
limits:
  max_node_executions: 10
  max_duration: 5m
  max_llm_calls: 5
"""

#: H8: A fans out to {B, C}; B is fast, C is the slow agent turn.
#: B->D and C->E let a mid-fan-out crash of the worker driving C be
#: told apart from an ordinary sequential crash. D is deliberately a
#: dead end (no outgoing edge): the engine is OR-join with a race-to-
#: terminal-sentinel semantics (ARCHITECTURE #4 — reaching `done` from
#: ANY branch cancels every other in-flight task, see engine.py
#: `_fire_edges`/`_drive`), so if D (fast) also routed to `done` it
#: would ALWAYS win the race and cancel C/E before C — the node this
#: check means to interrupt with a SIGKILL — ever got a chance to run,
#: with or without a kill. A node completing with no fired edges only
#: records `rs.stalled_node` (checked as a fallback AFTER the drive
#: loop's own `rs.tasks` empties); it does not set `rs.terminal`, so it
#: never pre-empts the loop — the run keeps waiting for C, and reaches
#: `done` only via E once C (and thus E) genuinely completes.
WF_PHASE2_FANOUT = """\
workflow: phase2_fanout
nodes:
  - id: a
    type: action
    action: repo.check_mr
    with:
      repo_host: github.com
      repo_path: phase2-fanout/a
      mr_id: "1"
  - id: b
    type: action
    action: repo.check_mr
    with:
      repo_host: github.com
      repo_path: phase2-fanout/b
      mr_id: "2"
  - id: c
    type: agent
    agent: ci_failure_analyst
    inputs:
      repo_path: phase2-slow-marker/fanout-c
      mr_id: "3"
      check: $nodes.a.outputs
  - id: d
    type: action
    action: repo.check_mr
    with:
      repo_host: github.com
      repo_path: phase2-fanout/d
      mr_id: "4"
  - id: e
    type: action
    action: repo.check_mr
    with:
      repo_host: github.com
      repo_path: phase2-fanout/e
      mr_id: "5"
edges:
  - from: a
    to: b
  - from: a
    to: c
  - from: b
    to: d
  - from: c
    to: e
  - from: e
    to: done
limits:
  max_node_executions: 20
  max_duration: 5m
  max_llm_calls: 5
"""

#: H9: one fast check then one slow agent turn — the "in flight" window
#: a heartbeat DB outage is induced during.
WF_PHASE2_HB = """\
workflow: phase2_hb_outage
nodes:
  - id: check
    type: action
    action: repo.check_mr
    with:
      repo_host: github.com
      repo_path: phase2-hb/pre
      mr_id: "1"
  - id: work
    type: agent
    agent: ci_failure_analyst
    inputs:
      repo_path: phase2-slow-marker/hb
      mr_id: "1"
      check: $nodes.check.outputs
edges:
  - from: check
    to: work
  - from: work
    to: done
limits:
  max_node_executions: 10
  max_duration: 5m
  max_llm_calls: 5
"""

RESULTS: list[tuple[str, bool, str]] = []


def check(name: str, ok: bool, detail: str = "") -> None:
    RESULTS.append((name, ok, detail))
    mark = "PASS" if ok else "FAIL"
    print(f"  [{mark}] {name}" + (f" — {detail}" if detail and not ok else ""))


def sign(body: dict[str, Any], secret: str, delivery: str) -> tuple[bytes, dict[str, str]]:
    raw = json.dumps(body).encode()
    sig = hmac.new(secret.encode(), raw, hashlib.sha256).hexdigest()
    return raw, {
        "X-Hub-Signature-256": f"sha256={sig}",
        "X-GitHub-Event": "pull_request",
        "X-GitHub-Delivery": delivery,
        "Content-Type": "application/json",
    }


def dsn_with_app_name(dsn: str, app_name: str) -> str:
    """Add/override ``?application_name=`` on a Postgres DSN.

    asyncpg forwards any DSN query parameter it doesn't itself recognise
    into the connection's ``server_settings`` (see
    ``asyncpg.connect_utils._parse_connect_dsn_and_args``), so this sets
    ``pg_stat_activity.application_name`` for every physical connection
    a worker's pool opens — no product-code change needed. The H9 check
    uses it to target ONE worker's connections for
    ``pg_terminate_backend`` without touching the other's.
    """
    parts = urlsplit(dsn)
    query = dict(parse_qsl(parts.query))
    query["application_name"] = app_name
    return urlunsplit(
        (parts.scheme, parts.netloc, parts.path, urlencode(query), parts.fragment)
    )


def run_cli(env: dict[str, str], *args: str) -> str:
    proc = subprocess.run(
        [sys.executable, "-m", "d3bs", *args],
        env=env, capture_output=True, text=True, timeout=60,
    )
    if proc.returncode != 0:
        raise RuntimeError(f"cli {args} failed: {proc.stdout} {proc.stderr}")
    return proc.stdout


async def main() -> int:
    #: Phase 2 (C3/H8/H9) adds ~1 minute to an otherwise ~60s run; opt
    #: out for a quick local pass with `python scripts/phase5_exit.py
    #: --skip-phase2` (the nightly job and the pytest wrapper both call
    #: this with no args, so they always run it).
    skip_phase2 = "--skip-phase2" in sys.argv[1:]
    admin = os.environ.get("D3BS_TEST_POSTGRES_DSN")
    if not admin:
        print("D3BS_TEST_POSTGRES_DSN required (admin DSN)")
        return 2
    import asyncpg
    from cryptography.fernet import Fernet

    dbname = f"d3bs_exit_{uuid.uuid4().hex[:8]}"
    conn = await asyncpg.connect(admin)
    await conn.execute(f'CREATE DATABASE "{dbname}"')
    await conn.close()
    parts = urlsplit(admin)
    dsn = urlunsplit((parts.scheme, parts.netloc, f"/{dbname}", parts.query, ""))

    tmpdir = TemporaryDirectory(prefix="d3bs-exit-")
    calls_log = Path(tmpdir.name) / "calls.jsonl"
    env = {
        **os.environ,
        "D3BS_DATABASE_URL": dsn,
        "D3BS_MASTER_KEY": Fernet.generate_key().decode(),
        "D3BS_FAKE_PROVIDERS": "1",
        "D3BS_FAKE_PROVIDERS_LOG": str(calls_log),
        "D3BS_TENANT_RUN_ROOT": str(Path(tmpdir.name) / "tenants"),
    }
    # The scripted LLM endpoint the serve process's real driver will call;
    # started before provisioning so cred-set can point llm.base_url at it.
    fake = fake_llm.FakeOpenAIServer(
        graph_ir=BUILDER_IR,
        chat_tool_call=CHAT_ADD_NODE,
        tool_replies={CI_DIAGNOSIS_TOOL: CI_DIAGNOSIS_ARGS},
        final_text="Done.",
        delay_marker=PHASE2_DELAY_MARKER,
        delay_seconds=PHASE2_DELAY_SECONDS,
    )
    fake.start()
    procs: list[subprocess.Popen[bytes]] = []
    pool: Any = None
    try:
        # ---- provision via the admin CLI (fidelity: the operator path)
        print("== provisioning tenants via d3bs tenant CLI ==")
        keys: dict[str, str] = {}
        hooks: dict[str, str] = {}
        for tenant in ("acme", "globex", "kappa"):
            out = run_cli(env, "tenant", "create", tenant, "--name", tenant.title())
            for line in out.splitlines():
                if line.startswith("webhook token:"):
                    hooks[tenant] = line.split(":", 1)[1].strip()
                if line.startswith("API key"):
                    keys[tenant] = line.split(":", 1)[1].strip()
            for key, value in (
                ("webhook.github.secret", SECRETS[tenant]),
                ("github.token", SENTINELS[tenant]),
                ("llm.provider", "openai-compatible"),
                ("llm.base_url", fake.base_url),
                ("llm.api_key", LLM_KEYS[tenant]),
                ("llm.model", "fake-model"),
            ):
                run_cli(
                    {**env, "CRED_VALUE": value},
                    "tenant", "cred-set", tenant, key, "--value-env", "CRED_VALUE",
                )
        auth = {t: {"Authorization": f"Bearer {keys[t]}"} for t in keys}

        # ---- topology: 1 serve + 2 workers
        print("== starting 1 serve + 2 workers ==")
        procs.append(subprocess.Popen(
            [sys.executable, "-m", "d3bs", "serve", "--port", str(PORT)],
            env=env, stdout=subprocess.DEVNULL, stderr=subprocess.STDOUT,
        ))
        for _ in range(2):
            procs.append(subprocess.Popen(
                [sys.executable, "-m", "d3bs", "worker",
                 "--tick-seconds", "0.3", "--lease-seconds", "10",
                 "--heartbeat-seconds", "2", "--grace-seconds", "2"],
                env=env, stdout=subprocess.DEVNULL, stderr=subprocess.STDOUT,
            ))
        async with httpx.AsyncClient(base_url=BASE, timeout=10) as client:
            # 40s, not the original 20s: this harness now runs several
            # extra worker processes back to back (Phase 2's tuned pair,
            # plus SIGKILL replacements) on top of 1 serve + 2 workers,
            # so a shared/loaded dev or CI box occasionally needs more
            # than 20s for `d3bs serve` to bind and answer its first
            # health check.
            for _ in range(200):
                try:
                    if (await client.get("/api/health")).status_code == 200:
                        break
                except httpx.TransportError:
                    pass
                await asyncio.sleep(0.2)
            else:
                raise RuntimeError("serve never came up")

            pool = await asyncpg.connect(dsn)

            # ---- C1: same workflow name per tenant, distinct content
            print("== C1: distinct projects / tenant-scoped catalog ==")
            for tenant, repo in (("acme", "acme/web"), ("globex", "globex/api")):
                resp = await client.put(
                    "/api/workflows/pr_triage",
                    headers=auth[tenant],
                    json={"yaml": WF_YAML + f"# project: {repo}\n"},
                )
                assert resp.status_code == 200, resp.text
            a = (await client.get("/api/workflows/pr_triage", headers=auth["acme"])).json()
            g = (await client.get("/api/workflows/pr_triage", headers=auth["globex"])).json()
            check("same name, tenant-scoped docs",
                  "# project: acme/web" in a["yaml"]
                  and "# project: globex/api" in g["yaml"])
            check("webhook_url per tenant",
                  a["webhook_url"] == f"/webhooks/github/{hooks['acme']}"
                  and g["webhook_url"] == f"/webhooks/github/{hooks['globex']}")

            # ---- C2: concurrent signed webhooks + the dedup matrix
            print("== C2: concurrent webhooks ==")
            def delivery(tenant: str, i: int) -> tuple[str, bytes, dict[str, str]]:
                body = {
                    "action": "opened",
                    "pull_request": {"number": i},
                    "repository": {"full_name": f"{tenant}/repo{i}"},
                }
                raw, headers = sign(body, SECRETS[tenant], f"dl-{tenant}-{i}")
                return f"/webhooks/github/{hooks[tenant]}", raw, headers

            posts = []
            for i in range(4):
                for tenant in ("acme", "globex"):
                    url, raw, headers = delivery(tenant, i)
                    posts.append(client.post(url, content=raw, headers=headers))
            responses = await asyncio.gather(*posts)
            check("8 interleaved deliveries queued",
                  all(r.status_code == 200 for r in responses),
                  str([r.status_code for r in responses]))

            # intra-tenant duplicate → 409
            url, raw, headers = delivery("acme", 0)
            dup = await client.post(url, content=raw, headers=headers)
            check("intra-tenant duplicate 409", dup.status_code == 409)

            # SAME delivery id to both tenants → both accepted
            shared_body = {"action": "opened", "pull_request": {"number": 99},
                           "repository": {"full_name": "shared/repo"}}
            r1 = await client.post(
                f"/webhooks/github/{hooks['acme']}",
                content=sign(shared_body, SECRETS["acme"], "dl-shared")[0],
                headers=sign(shared_body, SECRETS["acme"], "dl-shared")[1])
            r2 = await client.post(
                f"/webhooks/github/{hooks['globex']}",
                content=sign(shared_body, SECRETS["globex"], "dl-shared")[0],
                headers=sign(shared_body, SECRETS["globex"], "dl-shared")[1])
            check("same delivery id, two tenants: both run (per-tenant idempotency)",
                  r1.status_code == 200 and r2.status_code == 200)

            # acme-signed payload to globex's endpoint → 401
            raw, headers = sign(shared_body, SECRETS["acme"], "dl-cross")
            cross = await client.post(
                f"/webhooks/github/{hooks['globex']}", content=raw, headers=headers)
            check("cross-signed delivery rejected 401", cross.status_code == 401)

            # provider with no stored secret → 401, fail-secure, no HMAC —
            # and, since Phase 1 (M7), NO audit row: the signature-secret
            # lookup on this route runs unaudited on every unauthenticated
            # POST (hit or miss) precisely so a miss storm can't fill
            # credential_access_audit for free. Only a verified success
            # writes one (see the C3 section below).
            raw, headers = sign(shared_body, "irrelevant", "dl-nosecret")
            nosec = await client.post(
                f"/webhooks/gitlab/{hooks['acme']}", content=raw, headers=headers)
            unaudited_miss = await pool.fetchval(
                "SELECT COUNT(*) FROM credential_access_audit"
                " WHERE tenant_id='acme' AND key='webhook.gitlab.secret'")
            check("missing secret: 401, fail-secure, no HMAC, no audit row (M7)",
                  nosec.status_code == 401 and int(unaudited_miss) == 0)

            # ---- C3: all runs done across BOTH workers; audit isolation
            print("== C3: drive to done; credential isolation ==")
            async def wait_runs(tenant: str, expect: int) -> list[dict[str, Any]]:
                for _ in range(200):
                    runs = (await client.get(
                        "/api/runs?limit=50", headers=auth[tenant])).json()["runs"]
                    done = [r for r in runs if r["status"] == "done"]
                    if len(done) >= expect:
                        return done
                    await asyncio.sleep(0.3)
                raise RuntimeError(f"{tenant} runs never finished: {runs}")

            acme_runs = await wait_runs("acme", 5)   # 4 + shared
            await wait_runs("globex", 5)
            check("all webhook runs done (5 per tenant)", True)

            # "both workers claimed events" used to be a one-shot check
            # over the C2 batch's own claims — which of the 2 original
            # workers wins any given claim is scheduler timing, not a
            # property a single batch can assert deterministically (a
            # worker with even a modest process-startup head start can
            # drain the whole 10-event batch across a couple of its own
            # ticks before the other worker's first tick ever fires).
            # Mirrors tests/integration/test_worker_two_process.py's
            # test_two_workers_both_participate: tolerate a
            # single-owner outcome on any individual batch and retry
            # (bounded) until BOTH are observed — what still fails is a
            # genuine regression (one worker wedged, a fairness bug in
            # `claim`), not startup jitter. Runs against a dedicated
            # throwaway tenant, enqueued directly (bypassing HTTP
            # webhook signing) so it never creates an acme/globex run
            # and cannot perturb "stats scoped per tenant" below.
            print("== participation: both original workers claim events "
                  "(bounded retry) ==")
            from d3bs.core.workflow.work_queue import QueueEvent
            from d3bs.hosted.queue import PostgresWorkQueue
            from d3bs.hosted.secrets import PostgresCredentialStore
            from d3bs.hosted.tenants import create_tenant as hosted_create_tenant

            await hosted_create_tenant(pool, "probe", "Probe")
            probe_creds = PostgresCredentialStore(pool, env["D3BS_MASTER_KEY"])
            await probe_creds.set(
                "probe", "github.token", SENTINELS["probe"], accessor="test"
            )
            await pool.execute(
                "INSERT INTO workflows (tenant_id, name, yaml, created_at, updated_at)"
                " VALUES ('probe', 'pr_triage', $1, now(), now())",
                WF_YAML,
            )
            probe_queue = PostgresWorkQueue(pool)
            seen_owners: set[str] = set()
            attempt = 0
            for attempt in range(1, 6):
                for i in range(10):
                    await probe_queue.put(QueueEvent(
                        tenant_id="probe",
                        event_id=f"probe-{attempt}-{i}",
                        payload={
                            "provider": "github", "event_type": "x",
                            "workflow_name": "pr_triage",
                            "body": {"repository": {"full_name": "probe/repo"},
                                     "pull_request": {"number": i}},
                        },
                    ))
                deadline = time.monotonic() + 30
                while time.monotonic() < deadline:
                    rows = await pool.fetch(
                        "SELECT DISTINCT claimed_by FROM queue_events"
                        " WHERE tenant_id = 'probe' AND status = 'done'"
                    )
                    seen_owners = {r["claimed_by"] for r in rows}
                    if len(seen_owners) >= 2:
                        break
                    await asyncio.sleep(0.3)
                if len(seen_owners) >= 2:
                    break
            check(
                f"both workers claimed events (participation proven, {attempt} attempt(s))",
                len(seen_owners) >= 2, str(sorted(seen_owners)),
            )

            bad_audit = await pool.fetch(
                """
                SELECT a.audit_id FROM credential_access_audit a
                JOIN workflow_runs r ON r.run_id = a.run_id
                WHERE a.run_id IS NOT NULL AND a.tenant_id != r.tenant_id
                """)
            check("audit: zero cross-tenant resolves tied to runs", not bad_audit)

            calls = [json.loads(line) for line in calls_log.read_text().splitlines()]
            mismatch = [c for c in calls if c["token"] != SENTINELS.get(c["tenant"])]
            check("fakes: every provider call used its tenant's sentinel token",
                  bool(calls) and not mismatch,
                  f"{len(calls)} calls, {len(mismatch)} mismatched")

            # ---- C4: queue idempotency accounting + resume lock
            print("== C4: per-tenant idempotency + locks ==")
            # Scoped to acme/globex: the participation probe above (C3)
            # enqueues its own events under the throwaway 'probe' tenant
            # and — legitimately, depending on real scheduling — some
            # may be reclaimed (attempts > 1) after a lease lapse before
            # eventually landing 'done'; that's expected noise for a
            # tenant this section was never checking, not a violation of
            # "every done event exactly one attempt" below.
            rows = await pool.fetch(
                "SELECT tenant_id, event_id, attempts, status FROM queue_events"
                " WHERE tenant_id IN ('acme', 'globex')")
            # M6: the idempotency key is sha256(raw_body):{workflow}, not
            # the (unsigned) delivery-id header the "dl-shared" literal
            # used to end up in verbatim. The "same delivery id, two
            # tenants" send above posted BYTE-IDENTICAL `shared_body` to
            # both acme and globex, against the same-named "pr_triage"
            # workflow each registered in C1 — so both rows now share the
            # exact same event_id; tenant_id (the other half of the
            # queue's real (tenant_id, event_id) uniqueness) is what
            # still tells them apart. Compute the expected id the same
            # way the route does, from the exact bytes `sign()` produced.
            shared_event_id = (
                hashlib.sha256(json.dumps(shared_body).encode()).hexdigest()
                + ":pr_triage"
            )
            shared_rows = [r for r in rows if r["event_id"] == shared_event_id]
            check("cross-tenant duplicate ran once EACH",
                  len(shared_rows) == 2
                  and {r["tenant_id"] for r in shared_rows} == {"acme", "globex"})
            check("every done event exactly one attempt",
                  all(r["attempts"] == 1 for r in rows if r["status"] == "done"))

            resp = await client.put(
                "/api/workflows/parky", headers=auth["acme"], json={"yaml": WF_PARKY})
            assert resp.status_code == 200, resp.text
            resp = await client.post(
                "/api/workflows/parky/trigger", headers=auth["acme"], json={})
            run_id = resp.json()["run_id"]
            for _ in range(100):
                run = (await client.get(f"/api/runs/{run_id}", headers=auth["acme"])).json()
                if run["status"] == "parked" and run.get("wake_at"):
                    break
                await asyncio.sleep(0.3)
            assert run["status"] == "parked", run

            two = await asyncio.gather(
                client.post(f"/api/runs/{run_id}/resume", headers=auth["acme"],
                            json={"force": True}),
                client.post(f"/api/runs/{run_id}/resume", headers=auth["acme"],
                            json={"force": True}),
            )
            for _ in range(200):
                run = (await client.get(f"/api/runs/{run_id}", headers=auth["acme"])).json()
                if run["status"] == "done":
                    break
                await asyncio.sleep(0.3)
            execs = (await client.get(
                f"/api/runs/{run_id}/executions", headers=auth["acme"])).json()["executions"]
            timeline = [(e["node_id"], e["status"]) for e in execs]
            check("two concurrent resumes: exactly one drive (no duplicate nodes)",
                  run["status"] == "done"
                  and timeline == [("check", "ok"), ("nap", "ok"), ("check2", "ok")],
                  f"{[r.status_code for r in two]} {timeline}")

            # ---- C5: API scoping + SSE via the relay
            print("== C5: scoping + SSE ==")
            target = acme_runs[0]["run_id"]
            denied = []
            for path in (f"/api/runs/{target}", f"/api/runs/{target}/executions",
                         f"/api/runs/{target}/channels", f"/api/runs/{target}/events"):
                denied.append((await client.get(path, headers=auth["globex"])).status_code)
            denied.append((await client.post(
                f"/api/runs/{target}/resume", headers=auth["globex"])).status_code)
            check("cross-tenant access 404 everywhere", all(c == 404 for c in denied),
                  str(denied))
            a_total = (await client.get("/api/stats", headers=auth["acme"])).json()["total"]
            g_total = (await client.get("/api/stats", headers=auth["globex"])).json()["total"]
            check("stats scoped per tenant", a_total == 6 and g_total == 5,
                  f"acme={a_total} globex={g_total}")

            # live SSE through the relay: trigger another parky run and
            # watch worker-driven frames arrive at serve
            resp = await client.post(
                "/api/workflows/parky/trigger", headers=auth["acme"], json={})
            sse_run = resp.json()["run_id"]
            frames: list[dict[str, Any]] = []
            raw_bytes = b""
            async with client.stream(
                "GET", f"/api/runs/{sse_run}/events", headers=auth["acme"],
                timeout=30,
            ) as stream:
                async for line in stream.aiter_lines():
                    raw_bytes += line.encode() + b"\n"
                    if line.startswith("data: "):
                        frames.append(json.loads(line[6:]))
                    if any(f.get("event") == "run.parked" for f in frames):
                        break
            worker_frames = [f for f in frames if f.get("event", "").startswith("node.")]
            check("SSE relayed worker events to serve",
                  any(f.get("node") == "check" for f in worker_frames), str(frames[-3:]))
            check("SSE frames all belong to the tenant's run",
                  all(f.get("run_id") in (None, sse_run) or "run" in f for f in frames))
            leaked = [s for s in SENTINELS.values() if s.encode() in raw_bytes]
            check("no sentinel token in raw SSE bytes", not leaked, str(leaked))

            # ---- C6: AI builder end-to-end (real serve process + driver,
            # scripted fake LLM). generate under acme; copilot chat under
            # globex; key isolation proven on the wire AND in the audit.
            print("== C6: AI builder through the real serve + fake LLM ==")

            async def audit_mark() -> int:
                return int(await pool.fetchval(
                    "SELECT COALESCE(MAX(audit_id), 0) FROM credential_access_audit"))

            async def builder_audit_since(mark: int) -> list[Any]:
                return await pool.fetch(
                    "SELECT tenant_id, key, found FROM credential_access_audit"
                    " WHERE accessor = 'serve:builder' AND audit_id > $1", mark)

            def llm_key_hit(rows: list[Any], tenant: str) -> bool:
                return any(
                    r["tenant_id"] == tenant and r["key"] == "llm.api_key" and r["found"]
                    for r in rows)

            mark = await audit_mark()
            n_calls = len(fake.calls)
            gen = (await client.post(
                "/api/builder/generate", headers=auth["acme"],
                json={"description": "watch a PR and diagnose CI failures"},
                timeout=60)).json()
            gen_calls = list(fake.calls[n_calls:])
            gen_audit = await builder_audit_since(mark)
            check("builder generate ok on the real driver (no repair rounds)",
                  gen.get("ok") is True and gen.get("name_suggestion") == "pr_watch"
                  and gen.get("repair_rounds") == 0 and not gen.get("errors"),
                  str({k: gen.get(k) for k in ("ok", "errors", "repair_rounds", "detail")}))

            name = gen.get("name_suggestion") or "pr_watch"
            put = await client.put(
                f"/api/workflows/{name}", headers=auth["acme"],
                json={"yaml": gen.get("yaml") or ""})
            fence = await client.get(f"/api/workflows/{name}", headers=auth["globex"])
            check("generated yaml stored under acme; 404 across the fence",
                  put.status_code == 200 and fence.status_code == 404,
                  f"put={put.status_code} cross-read={fence.status_code}")

            mark = await audit_mark()
            n_calls = len(fake.calls)
            chat_frames: list[tuple[str, dict[str, Any]]] = []
            chat_event = ""
            async with client.stream(
                "POST", "/api/builder/chat/stream", headers=auth["globex"],
                json={"messages": [{"role": "user", "content": "add a 5 minute timer"}],
                      "doc": CHAT_DOC},
                timeout=60,
            ) as stream:
                async for line in stream.aiter_lines():
                    if line.startswith("event: "):
                        chat_event = line[len("event: "):].strip()
                    elif line.startswith("data: "):
                        chat_frames.append((chat_event, json.loads(line[len("data: "):])))
                        if chat_event in ("result", "error"):
                            break
            chat_calls = list(fake.calls[n_calls:])
            chat_audit = await builder_audit_since(mark)
            kinds = [k for k, _ in chat_frames]
            outcome = chat_frames[-1][1] if chat_frames else {}
            check("chat/stream: mutation frame(s) then the result frame",
                  bool(kinds) and kinds[-1] == "result" and "mutation" in kinds[:-1]
                  and outcome.get("changed") is True
                  and outcome.get("mutations") == [
                      {"tool": "add_node", "summary": "added timer node wait"}],
                  f"{kinds} {outcome.get('mutations') or outcome}")

            acme_bearer = f"Bearer {LLM_KEYS['acme']}"
            globex_bearer = f"Bearer {LLM_KEYS['globex']}"
            check("fake LLM: acme's generate used acme's sentinel key on every call",
                  len(gen_calls) >= 2
                  and all(c.authorization == acme_bearer for c in gen_calls),
                  str([(c.kind, c.authorization) for c in gen_calls]))
            check("fake LLM: globex's chat used globex's key; no cross-tenant key ever",
                  len(chat_calls) >= 2
                  and all(c.authorization == globex_bearer for c in chat_calls)
                  and {c.authorization for c in fake.calls}
                  <= {acme_bearer, globex_bearer},
                  str([(c.kind, c.authorization) for c in fake.calls]))

            check("audit: acme's builder call resolved ONLY acme creds (serve:builder)",
                  bool(gen_audit)
                  and {r["tenant_id"] for r in gen_audit} == {"acme"}
                  and llm_key_hit(gen_audit, "acme"),
                  str([(r["tenant_id"], r["key"]) for r in gen_audit]))
            check("audit: globex's chat turn resolved ONLY globex creds (serve:builder)",
                  bool(chat_audit)
                  and {r["tenant_id"] for r in chat_audit} == {"globex"}
                  and llm_key_hit(chat_audit, "globex"),
                  str([(r["tenant_id"], r["key"]) for r in chat_audit]))

            # ---- Phase 2 exit criteria (C3/H8/H9): real-process
            # durability checks, on tenant `kappa` and a dedicated,
            # short-leased pair of workers (see the constants above).
            if not skip_phase2:
                print("== Phase 2: stopping the original 2 workers "
                      "(a short-leased pair takes over for kappa) ==")
                original_workers = (procs[1], procs[2])
                for p in original_workers:
                    with contextlib_suppress():
                        p.send_signal(signal.SIGTERM)
                for p in original_workers:
                    with contextlib_suppress():
                        p.wait(timeout=15)

                worker_seq = itertools.count(1)
                p2_workers: dict[str, subprocess.Popen[bytes]] = {}

                def spawn_phase2_worker() -> tuple[subprocess.Popen[bytes], str]:
                    app_name = f"d3bs-phase2-worker-{next(worker_seq)}"
                    worker_env = {
                        **env, "D3BS_DATABASE_URL": dsn_with_app_name(dsn, app_name)
                    }
                    # Logged to a file (not DEVNULL, unlike the original
                    # 2 workers above) so a check that fails after a
                    # SIGKILL/connection-starvation round can print the
                    # relevant worker's own tail as evidence — see the
                    # H9 fail-stop check below, where this was what
                    # actually distinguished "never touched the run's
                    # lease row" from "silently swallowed a transient
                    # failure" while this section's approach was being
                    # worked out.
                    logf = open(Path(tmpdir.name) / f"{app_name}.log", "wb")  # noqa: SIM115
                    proc = subprocess.Popen(
                        [sys.executable, "-m", "d3bs", "worker", "-v",
                         "--tick-seconds", "0.3",
                         "--lease-seconds", str(PHASE2_LEASE_SECONDS),
                         "--heartbeat-seconds", str(PHASE2_HEARTBEAT_SECONDS),
                         "--grace-seconds", str(PHASE2_GRACE_SECONDS)],
                        env=worker_env, stdout=logf,
                        stderr=subprocess.STDOUT,
                    )
                    procs.append(proc)
                    return proc, app_name

                async def ensure_phase2_worker() -> tuple[subprocess.Popen[bytes], str]:
                    """Spawn a worker and confirm it survives startup.

                    Before the Phase 2 follow-up fix, `hosted/pg.py`'s
                    `init_pg` re-ran its "idempotent" DDL (in particular
                    the pgvector `ALTER TABLE ... ADD COLUMN IF NOT
                    EXISTS`) unconditionally on EVERY worker boot, even
                    once the schema had long since converged. That
                    statement still needs `context_documents`'s
                    `AccessExclusiveLock`, which — starting a worker into
                    THIS section's ALREADY-BUSY database (other workers
                    mid-drive, claiming/heartbeating) rather than a
                    quiescent one — could genuinely deadlock against
                    another worker's ordinary lock traffic on the same
                    tables. This function used to retry the spawn past
                    that crash.

                    `init_pg` now fast-paths a boot against an
                    already-migrated database: no advisory lock, no DDL,
                    just two idempotent DML statements — see that
                    module's docstring and
                    `tests/integration/test_init_pg_contention.py`. 6
                    consecutive full harness runs during this fix (24+
                    phase2-worker spawns into this exact already-busy
                    database, including the H8/H9 SIGKILL-replacement
                    spawns below) produced zero startup crashes, so this
                    no longer retries — a startup crash here now
                    indicates a real regression worth surfacing
                    immediately, not the known deadlock class this used
                    to paper over.
                    """
                    proc, name = spawn_phase2_worker()
                    await asyncio.sleep(1.5)
                    if proc.poll() is not None:
                        raise RuntimeError(
                            f"phase2 worker {name} exited during startup "
                            f"(rc={proc.returncode}) — see its own log under "
                            f"{tmpdir.name}"
                        )
                    return proc, name

                for _ in range(2):
                    p, name = await ensure_phase2_worker()
                    p2_workers[name] = p

                async def owning_worker(
                    run_id: str,
                ) -> tuple[subprocess.Popen[bytes] | None, str | None]:
                    owner_id = await pool.fetchval(
                        "SELECT owner_id FROM workflow_runs WHERE run_id = $1", run_id
                    )
                    if not owner_id:
                        return None, None
                    pid = int(owner_id.split(":")[1])
                    proc = next(
                        (p for p in p2_workers.values() if p.pid == pid), None
                    )
                    return proc, owner_id

                async def owner_epoch_column_exists() -> bool:
                    row = await pool.fetchval(
                        "SELECT 1 FROM information_schema.columns"
                        " WHERE table_name = 'workflow_runs'"
                        "   AND column_name = 'owner_epoch'"
                    )
                    return row is not None

                async def wait_run_status(
                    run_id: str, target: str, *, deadline: float
                ) -> str | None:
                    status: str | None = None
                    while time.monotonic() < deadline:
                        status = await pool.fetchval(
                            "SELECT status FROM workflow_runs WHERE run_id = $1", run_id
                        )
                        if status == target:
                            return status
                        await asyncio.sleep(0.2)
                    return status

                async def terminal_execs(run_id: str, node_id: str) -> int:
                    rows = await pool.fetch(
                        "SELECT status FROM node_executions"
                        " WHERE run_id = $1 AND node_id = $2",
                        run_id, node_id,
                    )
                    return sum(1 for r in rows if r["status"] != "started")

                # ---- C3: a webhook-triggered run that outlives the queue lease
                print("== Phase 2 / C3: webhook run outlives the queue lease "
                      f"(lease={PHASE2_LEASE_SECONDS}s, node~{PHASE2_DELAY_SECONDS}s) ==")
                resp = await client.put(
                    "/api/workflows/phase2_c3_lease", headers=auth["kappa"],
                    json={"yaml": WF_PHASE2_C3},
                )
                assert resp.status_code == 200, resp.text

                c3_body = {
                    "action": "opened",
                    "pull_request": {"number": 900001},
                    "repository": {"full_name": f"{PHASE2_DELAY_MARKER}/c3"},
                }
                raw, headers = sign(c3_body, SECRETS["kappa"], "dl-phase2-c3")
                provider_lines_before = (
                    len(calls_log.read_text().splitlines()) if calls_log.exists() else 0
                )
                t0 = time.monotonic()
                resp = await client.post(
                    f"/webhooks/github/{hooks['kappa']}", content=raw, headers=headers
                )
                check("phase2/C3: webhook accepted", resp.status_code == 200,
                      str(resp.status_code))

                expected_event_id = (
                    hashlib.sha256(raw).hexdigest() + ":phase2_c3_lease"
                )
                c3_run_id: str | None = None
                observed_acked_while_running = False
                deadline = time.monotonic() + PHASE2_DELAY_SECONDS + 10
                while time.monotonic() < deadline:
                    qrow = await pool.fetchrow(
                        "SELECT run_id, status FROM queue_events"
                        " WHERE tenant_id = 'kappa' AND event_id = $1",
                        expected_event_id,
                    )
                    if qrow and qrow["run_id"]:
                        c3_run_id = qrow["run_id"]
                        rstatus = await pool.fetchval(
                            "SELECT status FROM workflow_runs WHERE run_id = $1",
                            c3_run_id,
                        )
                        if qrow["status"] == "done" and rstatus == "running":
                            observed_acked_while_running = True
                            break
                    await asyncio.sleep(0.15)
                check(
                    "phase2/C3: queue event acked (run_id stamped, status=done) "
                    "BEFORE the run finished (C3 fix: dispatch acks before driving)",
                    observed_acked_while_running and c3_run_id is not None,
                    f"run_id={c3_run_id}",
                )

                if c3_run_id is not None:
                    c3_status = await wait_run_status(
                        c3_run_id, "done",
                        deadline=time.monotonic() + PHASE2_DELAY_SECONDS + 20,
                    )
                    elapsed = time.monotonic() - t0
                    check("phase2/C3: the run eventually completes done",
                          c3_status == "done", f"status={c3_status} elapsed={elapsed:.1f}s")
                    check(
                        "phase2/C3: the node genuinely outlived the queue lease "
                        f"(lease={PHASE2_LEASE_SECONDS}s, elapsed={elapsed:.1f}s)",
                        elapsed > PHASE2_LEASE_SECONDS,
                    )
                    n_runs = await pool.fetchval(
                        "SELECT COUNT(*) FROM workflow_runs"
                        " WHERE tenant_id = 'kappa' AND workflow_name = 'phase2_c3_lease'"
                    )
                    check(
                        "phase2/C3: exactly one run row for this delivery "
                        "(no duplicate dispatch)",
                        int(n_runs) == 1, str(n_runs),
                    )
                    new_lines = calls_log.read_text().splitlines()[provider_lines_before:]
                    provider_calls = [json.loads(line) for line in new_lines]
                    fetch_calls = [
                        c for c in provider_calls
                        if c.get("tenant") == "kappa" and c.get("method") == "fetch_mr_state"
                    ]
                    pipeline_calls = [
                        c for c in provider_calls
                        if c.get("tenant") == "kappa"
                        and c.get("method") == "latest_pipeline_status"
                    ]
                    check(
                        "phase2/C3: no duplicate provider side effect "
                        "(check node ran exactly once)",
                        len(fetch_calls) == 1 and len(pipeline_calls) == 1,
                        f"fetch={len(fetch_calls)} pipeline={len(pipeline_calls)}",
                    )
                else:
                    check("phase2/C3: the run eventually completes done", False, "no run_id")
                    check("phase2/C3: exactly one run row for this delivery "
                          "(no duplicate dispatch)", False, "no run_id")
                    check("phase2/C3: no duplicate provider side effect "
                          "(check node ran exactly once)", False, "no run_id")

                # ---- H8: SIGKILL the worker driving a slow mid-fan-out branch
                print("== Phase 2 / H8: mid-fan-out SIGKILL ==")
                resp = await client.put(
                    "/api/workflows/phase2_fanout", headers=auth["kappa"],
                    json={"yaml": WF_PHASE2_FANOUT},
                )
                assert resp.status_code == 200, resp.text
                resp = await client.post(
                    "/api/workflows/phase2_fanout/trigger", headers=auth["kappa"], json={}
                )
                assert resp.status_code == 202, resp.text
                h8_run_id = resp.json()["run_id"]

                b_done = c_started = False
                deadline = time.monotonic() + 15
                while time.monotonic() < deadline and not (b_done and c_started):
                    rows = await pool.fetch(
                        "SELECT node_id, status FROM node_executions WHERE run_id = $1",
                        h8_run_id,
                    )
                    b_done = any(
                        r["node_id"] == "b" and r["status"] != "started" for r in rows
                    )
                    c_started = any(
                        r["node_id"] == "c" and r["status"] == "started" for r in rows
                    )
                    if not (b_done and c_started):
                        await asyncio.sleep(0.1)
                check(
                    "phase2/H8: B completed while C was still in flight "
                    "(observed before the SIGKILL)",
                    b_done and c_started,
                )

                # Everything from here to `killed.kill()` is the
                # SIGKILL-decision gap the delay above (PHASE2_DELAY_
                # SECONDS) has to outlast — kept to the single query
                # that's actually required (who owns the run) so a
                # loaded machine has as little chance as possible to
                # let C finish and the drive move on to E before the
                # kill lands.
                killed, h8_owner_id = await owning_worker(h8_run_id)
                check(
                    "phase2/H8: found the owning worker process to SIGKILL",
                    killed is not None,
                    f"owner_id={h8_owner_id!r} pids={[p.pid for p in p2_workers.values()]}",
                )
                if killed is not None:
                    killed_name = next(
                        n for n, p in p2_workers.items() if p is killed
                    )
                    killed.kill()

                # The reaper only reclaims this run once its lease
                # actually expires (several seconds from now), so
                # `owner_epoch` (if the column exists) is still the
                # pre-kill value here — safe to check for and read AFTER
                # the kill rather than adding another query to the gap
                # above.
                has_owner_epoch = await owner_epoch_column_exists()
                epoch_before = (
                    await pool.fetchval(
                        "SELECT owner_epoch FROM workflow_runs WHERE run_id = $1",
                        h8_run_id,
                    )
                    if has_owner_epoch else None
                )
                if killed is not None:
                    with contextlib_suppress():
                        killed.wait(timeout=10)
                    del p2_workers[killed_name]
                    p, name = await ensure_phase2_worker()
                    p2_workers[name] = p

                h8_status = await wait_run_status(
                    h8_run_id, "done",
                    deadline=time.monotonic() + PHASE2_DELAY_SECONDS
                    + PHASE2_LEASE_SECONDS + PHASE2_GRACE_SECONDS + 25,
                )
                check(
                    "phase2/H8: run completes done after the replacement worker "
                    "takes over",
                    h8_status == "done", f"status={h8_status}",
                )
                d_ok = await terminal_execs(h8_run_id, "d")
                e_ok = await terminal_execs(h8_run_id, "e")
                c_ok = await terminal_execs(h8_run_id, "c")
                check("phase2/H8: D executed exactly once", d_ok == 1, f"d_ok={d_ok}")
                check("phase2/H8: E executed exactly once", e_ok == 1, f"e_ok={e_ok}")
                check(
                    "phase2/H8: C reached a terminal status exactly once "
                    "(the killed worker never got to write C's completion)",
                    c_ok == 1, f"c_ok={c_ok}",
                )
                if d_ok != 1 or e_ok != 1 or c_ok != 1:
                    debug_rows = await pool.fetch(
                        "SELECT node_id, seq, attempt, status, started_at, finished_at,"
                        " error FROM node_executions WHERE run_id = $1 ORDER BY seq",
                        h8_run_id,
                    )
                    print("  (unexpected node_executions for the phase2/H8 run:)")
                    for r in debug_rows:
                        print(f"    {dict(r)}")
                    run_row = await pool.fetchrow(
                        "SELECT run_id, tenant_id, workflow_name, status, status_reason,"
                        " owner_id, lease_expires_at, claimed_at, wake_at, updated_at"
                        " FROM workflow_runs WHERE run_id = $1",
                        h8_run_id,
                    )
                    print(f"  (phase2/H8 workflow_runs row: {dict(run_row) if run_row else None})")
                    other_runs = await pool.fetch(
                        "SELECT run_id, workflow_name, status, owner_id, wake_at, updated_at"
                        " FROM workflow_runs WHERE tenant_id = 'kappa' AND run_id != $1"
                        " ORDER BY updated_at DESC LIMIT 10",
                        h8_run_id,
                    )
                    print("  (other recent kappa runs, for cross-checking interleaved log lines:)")
                    for r in other_runs:
                        print(f"    {dict(r)}")
                    for app_name_dbg, proc_dbg in p2_workers.items():
                        logpath = Path(tmpdir.name) / f"{app_name_dbg}.log"
                        print(f"  ({app_name_dbg} pid={proc_dbg.pid} log, last 60 lines:)")
                        for line in logpath.read_text(errors="replace").splitlines()[-60:]:
                            print(f"    {line}")
                if has_owner_epoch:
                    epoch_after = await pool.fetchval(
                        "SELECT owner_epoch FROM workflow_runs WHERE run_id = $1",
                        h8_run_id,
                    )
                    check(
                        "phase2/H8: owner_epoch changed across the kill+reclaim "
                        "(PR 2.1 probe)",
                        epoch_before is not None and epoch_after is not None
                        and epoch_after != epoch_before,
                        f"before={epoch_before} after={epoch_after}",
                    )
                else:
                    print(
                        "  [SKIP] phase2/H8 owner_epoch assertion: needs PR 2.1 "
                        "(owner_epoch column not present on workflow_runs)"
                    )

                # ---- H9: heartbeat DB outage fail-stops the owning worker
                print("== Phase 2 / H9: heartbeat DB outage fail-stops the worker ==")
                resp = await client.put(
                    "/api/workflows/phase2_hb_outage", headers=auth["kappa"],
                    json={"yaml": WF_PHASE2_HB},
                )
                assert resp.status_code == 200, resp.text
                resp = await client.post(
                    "/api/workflows/phase2_hb_outage/trigger",
                    headers=auth["kappa"], json={},
                )
                assert resp.status_code == 202, resp.text
                h9_run_id = resp.json()["run_id"]

                work_started = False
                deadline = time.monotonic() + 15
                while time.monotonic() < deadline and not work_started:
                    st = await pool.fetchval(
                        "SELECT status FROM node_executions"
                        " WHERE run_id = $1 AND node_id = 'work'"
                        " ORDER BY seq DESC LIMIT 1",
                        h9_run_id,
                    )
                    work_started = st == "started"
                    if not work_started:
                        await asyncio.sleep(0.1)
                check(
                    "phase2/H9: the slow node is in flight before inducing the outage",
                    work_started,
                )

                target_proc, h9_owner_id = await owning_worker(h9_run_id)
                target_name = (
                    next((n for n, p in p2_workers.items() if p is target_proc), None)
                    if target_proc is not None else None
                )
                check(
                    "phase2/H9: found the owning worker to starve of its "
                    "Postgres connections",
                    target_proc is not None,
                    f"owner_id={h9_owner_id!r} pids={[p.pid for p in p2_workers.values()]}",
                )

                outage_started = time.monotonic()
                died_at: float | None = None
                if target_proc is not None:
                    # Terminating an IDLE pooled connection is invisible
                    # to the app: asyncpg's protocol notices the closed
                    # socket via `connection_lost` and the pool quietly
                    # swaps in a fresh connection on the next acquire,
                    # all before `heartbeat()`'s own query ever runs
                    # (confirmed: hammering every idle+active connection
                    # every 0.25s for 20s terminated 60+ connections with
                    # zero observed impact). Filtering to `state =
                    # 'active'` only catches a connection genuinely
                    # mid-query — but `heartbeat()`'s UPDATE takes
                    # microseconds, so blindly polling for that window is
                    # still a near-miss lottery (confirmed too: it caught
                    # the tick loop's own, far more frequent,
                    # `reap_expired` query instead — a HANDLED failure,
                    # logged and shrugged off, never fail-stopping the
                    # worker).
                    #
                    # Make the window seconds wide instead of
                    # milliseconds: hold a `FOR UPDATE` row lock on this
                    # run's `workflow_runs` row from a second connection.
                    # `heartbeat()`'s own `UPDATE ... WHERE owner_id=$1
                    # AND run_id = ANY($2)` needs the SAME row lock, so
                    # it blocks — sitting `state = 'active'` (blocked on
                    # a lock is still "active" to Postgres) for as long
                    # as the lock is held, not a few microseconds. A
                    # leisurely poll now reliably lands the kill on
                    # heartbeat's in-flight (blocked) UPDATE, and
                    # `pg_terminate_backend` ends a lock wait exactly
                    # like it ends a running query.
                    lock_conn = await asyncpg.connect(dsn)
                    await lock_conn.execute("BEGIN")
                    await lock_conn.fetchrow(
                        "SELECT 1 FROM workflow_runs WHERE run_id = $1 FOR UPDATE",
                        h9_run_id,
                    )
                    try:
                        # Terminate EVERY connection this worker holds,
                        # not just ones caught `state = 'active'`: the
                        # row lock above makes heartbeat's blocked UPDATE
                        # linger for as long as the lock is held (not
                        # microseconds), so it should be reliably
                        # catchable either way — but relying solely on
                        # the `state` filter proved to still
                        # occasionally miss it under a loaded shared
                        # machine (confirmed: it kept catching the tick
                        # loop's own, far more frequent, `reap_expired`
                        # query instead, a HANDLED failure that never
                        # fail-stopped the worker). Killing idle
                        # connections too costs nothing extra — the pool
                        # just quietly replaces them — and removes the
                        # `state` filter as a variable.
                        deadline = outage_started + 30
                        while time.monotonic() < deadline:
                            await pool.execute(
                                "SELECT pg_terminate_backend(pid) FROM pg_stat_activity"
                                " WHERE application_name = $1 AND pid <> pg_backend_pid()",
                                target_name,
                            )
                            if target_proc.poll() is not None:
                                died_at = time.monotonic()
                                break
                            await asyncio.sleep(0.05)
                    finally:
                        with contextlib_suppress():
                            await lock_conn.execute("ROLLBACK")
                        await lock_conn.close()

                fail_stop_elapsed = (
                    (died_at - outage_started) if died_at is not None else None
                )
                # heartbeat_max_failures is fixed at 3 in hosted/worker.py
                # (not CLI-tunable) — 3 * heartbeat_seconds is the minimum
                # possible time to fail-stop; generous buffer on top for
                # scheduling/CI jitter and for the outage loop's own
                # 30s deadline above.
                grace = 35.0
                check(
                    "phase2/H9: the starved worker fail-stops (exits non-zero) "
                    "within the grace window",
                    died_at is not None
                    and target_proc is not None
                    and target_proc.returncode not in (0, None)
                    and fail_stop_elapsed is not None and fail_stop_elapsed < grace,
                    f"returncode={target_proc.returncode if target_proc else None} "
                    f"elapsed={fail_stop_elapsed}",
                )
                if died_at is None and target_name is not None:
                    logpath = Path(tmpdir.name) / f"{target_name}.log"
                    print(f"  (starved worker never exited — its own log, {logpath.name}, "
                          "last 40 lines:)")
                    for line in logpath.read_text(errors="replace").splitlines()[-40:]:
                        print(f"    {line}")

                if target_name is not None:
                    p2_workers.pop(target_name, None)
                p, name = await ensure_phase2_worker()
                p2_workers[name] = p
                check(
                    "phase2/H9: the harness's supervisor restarted a worker "
                    "(pool back to 2)",
                    len(p2_workers) == 2
                    and all(p.poll() is None for p in p2_workers.values()),
                )

                h9_status = await wait_run_status(
                    h9_run_id, "done",
                    deadline=time.monotonic() + PHASE2_DELAY_SECONDS
                    + PHASE2_LEASE_SECONDS + PHASE2_GRACE_SECONDS + 25,
                )
                check(
                    "phase2/H9: the run is reaped and completed by another worker",
                    h9_status == "done", f"status={h9_status}",
                )
                work_ok = await terminal_execs(h9_run_id, "work")
                check(
                    "phase2/H9: the work node reached a terminal status exactly once",
                    work_ok == 1, f"work_ok={work_ok}",
                )
            else:
                print("== Phase 2 (C3/H8/H9) SKIPPED (--skip-phase2) ==")

        print()
        failed = [r for r in RESULTS if not r[1]]
        print(f"== {len(RESULTS) - len(failed)}/{len(RESULTS)} checks passed ==")
        print("Adaptation: synthetic signed payloads + recording fakes + a scripted")
        print("fake LLM endpoint + the local credential_access_audit stand in for")
        print("real provider/LLM traffic and AWS Secrets Manager auditing")
        print("(see docs/hosted.md).")
        if skip_phase2:
            print("Phase 2 durability checks (C3/H8/H9) SKIPPED (--skip-phase2).")
        else:
            print("Phase 2 durability checks (C3 lease-outlive, H8 mid-fan-out")
            print("SIGKILL, H9 heartbeat DB outage) included above.")
        return 1 if failed else 0
    finally:
        with contextlib_suppress():
            fake.stop()
        for proc in procs:
            with contextlib_suppress():
                proc.send_signal(signal.SIGTERM)
        for proc in procs:
            with contextlib_suppress():
                proc.wait(timeout=15)
        # A worker whose event loop is wedged on a query against a
        # database this same `finally` is about to DROP (e.g. one still
        # reconnecting after the Phase 2 H9 outage's `pg_terminate_backend`
        # storm) can miss its SIGTERM's `add_signal_handler` callback for
        # a while — `wait(timeout=15)` above then just times out
        # (swallowed by `contextlib_suppress`), leaving the process
        # running: an orphan that outlives this run, keeps a scratch
        # database connection open, and burns CPU competing with every
        # later invocation of this harness (the exact failure mode the
        # PR 2.8 brief's "kill orphaned workers" note warns about).
        # SIGKILL anything still alive rather than hoping a future run
        # notices.
        for proc in procs:
            if proc.poll() is None:
                with contextlib_suppress():
                    proc.kill()
        for proc in procs:
            with contextlib_suppress():
                proc.wait(timeout=10)
        if pool is not None:
            await pool.close()
        conn = await asyncpg.connect(admin)
        await conn.execute(f'DROP DATABASE IF EXISTS "{dbname}" WITH (FORCE)')
        await conn.close()
        tmpdir.cleanup()


class contextlib_suppress:
    def __enter__(self) -> None:
        return None

    def __exit__(self, *exc: object) -> bool:
        return True


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
