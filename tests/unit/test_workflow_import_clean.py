"""The vendor-neutrality invariant, enforced.

``core/workflow/`` is the engine core: it must not import
``claude_agent_sdk`` — directly or through the two modules that do
(``core.stage_runner``, ``core.tool_server``). Agent execution enters
through the injected ``StageRunner`` callable; the Claude driver is
wired only in ``d3bs.workflow_runtime``. It also must not import
``d3bs.core.pipeline`` — the frozen legacy pipeline (Phase 3, decision
#2): the types the engine needs (``StageSpec``/``StageResult``/
``StageRunner``/``PipelineError``/``resolve_ref``) live in
``core/workflow/stage.py`` instead, and ``core.pipeline`` re-exports
them for its own (legacy) callers.

``api/`` has a related but weaker invariant: it must not import
``d3bs.hosted`` *at module level* (the no-postgres unit leg would fail
to even collect the test suite otherwise — ``d3bs.hosted`` pulls in
``asyncpg``, which is an optional extra). Unlike the engine core, ``api/``
modules are allowed to import ``d3bs.hosted`` lazily inside a function
body (every hosted object reaches a route via ``app.state``, injected by
``_serve_lifespan`` in ``api/app.py``) — see ``ARCHITECTURE.md`` §12.

Enforcement, three layers: an AST scan of every workflow-core file for
forbidden import statements at any nesting (strict-anywhere); a
module-level-only AST scan of every ``api/`` file for ``d3bs.hosted``
imports; and a subprocess import proving the package loads without
pulling the SDK into ``sys.modules``.
"""

from __future__ import annotations

import ast
import subprocess
import sys
from pathlib import Path

import d3bs.core.workflow as workflow_pkg

WORKFLOW_DIR = Path(workflow_pkg.__file__).parent

FORBIDDEN = (
    "claude_agent_sdk",
    "d3bs.core.stage_runner",
    "d3bs.core.tool_server",
    # Phase 3 legacy freeze (decision #2): the legacy pipeline is frozen
    # and removed at v0.3. StageSpec/StageResult/StageRunner/PipelineError/
    # resolve_ref moved to core/workflow/stage.py precisely so the engine
    # core never needs core.pipeline again.
    "d3bs.core.pipeline",
)

#: api/-only, module-level-only (see module docstring): lazy, function-local
#: imports of these are fine and are how api/app.py wires hosted objects.
API_MODULE_LEVEL_FORBIDDEN = ("d3bs.hosted",)


def _imports_of(path: Path) -> list[str]:
    import d3bs

    root = Path(d3bs.__file__).parent
    pkg_parts = ["d3bs", *path.relative_to(root).parent.parts]
    tree = ast.parse(path.read_text(), filename=str(path))
    found: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            found.extend(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            if node.level > 0:
                # resolve relative imports against the file's real package
                base = ".".join(pkg_parts[: len(pkg_parts) - (node.level - 1)])
                found.append(f"{base}.{node.module or ''}".rstrip("."))
            elif node.module:
                found.append(node.module)
    return found


def _scan_dirs() -> list[Path]:
    import d3bs

    root = Path(d3bs.__file__).parent
    dirs = [WORKFLOW_DIR, root / "runtime", root / "api"]
    export_dir = root / "export"
    if export_dir.is_dir():
        dirs.append(export_dir)
    return dirs


def test_ast_no_forbidden_imports_in_workflow_core() -> None:
    offenders: list[str] = []
    for path in sorted(p for d in _scan_dirs() for p in d.glob("*.py")):
        for imported in _imports_of(path):
            for forbidden in FORBIDDEN:
                if imported == forbidden or imported.startswith(forbidden + "."):
                    offenders.append(f"{path.name} imports {imported}")
                # relative ..stage_runner / ..tool_server resolve to d3bs.core.*
        if any(
            imported in ("d3bs.core.stage_runner", "d3bs.core.tool_server")
            for imported in _imports_of(path)
        ):
            pass  # covered above
    assert offenders == [], f"vendor-SDK imports leaked into the engine core: {offenders}"


def _module_level_imports_of(path: Path) -> list[str]:
    """Like ``_imports_of``, but only ``import``/``from`` statements that
    are direct children of the module body — not inside a function, a
    ``TYPE_CHECKING`` guard, or any other nested block. This is the
    weaker, api/-appropriate check: it lets a route handler import
    ``d3bs.hosted`` lazily (the established pattern — see api/app.py's
    ``_serve_lifespan`` and api/workflows.py's ``trigger_workflow``,
    which imports ``hosted.dispatch`` inside the handler) while still
    catching an accidental module-level import that would break the
    no-postgres unit leg at collection time. PR 3.5 removed api/auth.py's
    own lazy hosted import — auth now reaches Postgres only through
    ``TenantDirectory.verify_token`` on ``app.state.tenant_directory``,
    no ``d3bs.hosted`` import at all — see ``test_api_no_asyncpg_or_pool_tokens``
    below for the stronger rule that replaced it.
    """
    import d3bs

    root = Path(d3bs.__file__).parent
    pkg_parts = ["d3bs", *path.relative_to(root).parent.parts]
    tree = ast.parse(path.read_text(), filename=str(path))
    found: list[str] = []
    for node in tree.body:  # TOP-LEVEL statements only — no ast.walk
        if isinstance(node, ast.Import):
            found.extend(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            if node.level > 0:
                base = ".".join(pkg_parts[: len(pkg_parts) - (node.level - 1)])
                found.append(f"{base}.{node.module or ''}".rstrip("."))
            elif node.module:
                found.append(node.module)
    return found


#: PR 3.5: `api/` reaches Postgres only through the `TenantDirectory`/
#: `ClaimableStore` Protocol methods on `app.state.base_store`/
#: `tenant_directory` (`core/workflow/store_protocol.py`) — never a raw
#: asyncpg pool. A plain TEXT scan, not AST: both tokens are banned as
#: SUBSTRINGS anywhere in a file (comments/docstrings included), matching
#: the brief's acceptance check verbatim (`grep -rn "asyncpg\|_pool"
#: src/d3bs/api`).
API_BANNED_TOKENS = ("asyncpg", "_pool")


def _banned_token_hits(paths: list[Path], tokens: tuple[str, ...]) -> list[str]:
    offenders: list[str] = []
    for path in paths:
        for lineno, line in enumerate(path.read_text().splitlines(), start=1):
            for token in tokens:
                if token in line:
                    offenders.append(f"{path.name}:{lineno}: contains {token!r}")
    return offenders


def test_api_no_asyncpg_or_pool_tokens() -> None:
    import d3bs

    root = Path(d3bs.__file__).parent
    api_dir = root / "api"
    offenders = _banned_token_hits(sorted(api_dir.rglob("*.py")), API_BANNED_TOKENS)
    assert offenders == [], (
        "api/ must reach Postgres only through TenantDirectory/ClaimableStore "
        f"Protocol methods, never a raw asyncpg pool: {offenders}"
    )


def test_api_no_asyncpg_or_pool_tokens_catches_a_reintroduced_pool_call(
    tmp_path: Path,
) -> None:
    """Test the test: a negative fixture with a reintroduced ``_pool(``
    call must fail the same scan the real api/ tree is checked against
    above — proves the hygiene rule actually catches a regression rather
    than vacuously passing on an api/ tree that happens to be clean today."""
    bad = tmp_path / "bad_module.py"
    bad.write_text(
        "async def leak(store):\n"
        "    pool = await store._pool()\n"
        "    return pool\n"
    )
    offenders = _banned_token_hits([bad], API_BANNED_TOKENS)
    assert offenders, "the scan must flag a reintroduced `_pool(` call"

    clean = tmp_path / "clean_module.py"
    clean.write_text(
        "async def ok(directory):\n"
        "    return await directory.verify_token('t')\n"
    )
    assert _banned_token_hits([clean], API_BANNED_TOKENS) == []


def test_api_no_module_level_hosted_import() -> None:
    """``api/`` may import ``d3bs.hosted`` lazily (inside a function —
    see the module docstring) but never at module level: that would pull
    ``asyncpg`` in at import time and break the no-postgres unit leg
    before a single test runs, closing the M22 / architecture-spot-check
    gap (the old AST test scanned api/ only for the SDK-related
    ``FORBIDDEN`` tuple, never for ``d3bs.hosted``).
    """
    import d3bs

    root = Path(d3bs.__file__).parent
    api_dir = root / "api"
    offenders: list[str] = []
    for path in sorted(api_dir.glob("*.py")):
        for imported in _module_level_imports_of(path):
            for forbidden in API_MODULE_LEVEL_FORBIDDEN:
                if imported == forbidden or imported.startswith(forbidden + "."):
                    offenders.append(f"{path.name} imports {imported} at module level")
    assert offenders == [], f"d3bs.hosted imported at module level in api/: {offenders}"


def test_no_module_level_sdk_import_in_entry_chain() -> None:
    """The whole CLI/runtime chain must import without the claude extra.

    Module-level scan only — these modules legitimately import the SDK
    lazily inside functions (the driver layer), unlike core/workflow which
    stays strict-anywhere.
    """
    import d3bs

    root = Path(d3bs.__file__).parent
    modules = [
        # PR 3.2 split the former single `cli.py` into a package — scan
        # every module in it, not a single hardcoded file.
        *sorted((root / "cli").glob("*.py")),
        root / "workflow_runtime.py",
        root / "orchestrator.py",
        root / "agent_runner.py",
        root / "core" / "worker.py",
        root / "core" / "handler_registry.py",
        root / "core" / "stage_runner.py",
        root / "core" / "tool_server.py",
        root / "core" / "toolcore.py",
        root / "core" / "drivers" / "__init__.py",
    ]
    offenders: list[str] = []
    for path in modules:
        tree = ast.parse(path.read_text(), filename=str(path))
        for node in tree.body:  # TOP-LEVEL statements only
            names: list[str] = []
            if isinstance(node, ast.Import):
                names = [a.name for a in node.names]
            elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
                names = [node.module]
            for name in names:
                if name == "claude_agent_sdk" or name.startswith("claude_agent_sdk."):
                    offenders.append(f"{path.name}:{node.lineno}")
    assert offenders == [], f"module-level SDK imports crept back: {offenders}"


def test_subprocess_import_leaves_sdk_out_of_sys_modules() -> None:
    code = (
        "import sys; "
        "import d3bs.core.workflow; "
        "import d3bs.core.workflow.engine; "
        "import d3bs.core.workflow.builtin_actions; "
        "import d3bs.workflows; "
        "import d3bs.runtime; "
        "import d3bs.runtime.server; "
        "import d3bs.api; "
        "import d3bs.api.app; "
        "import d3bs.cli; "
        "import d3bs.workflow_runtime; "
        "import d3bs.orchestrator; "
        "import d3bs.daemon; "
        "bad = [m for m in sys.modules if m.startswith('claude_agent_sdk')]; "
        "sys.exit(1 if bad else 0)"
    )
    proc = subprocess.run(
        [sys.executable, "-c", code], capture_output=True, text=True, timeout=60
    )
    assert proc.returncode == 0, (
        "importing the workflow core pulled claude_agent_sdk into "
        f"sys.modules\nstderr: {proc.stderr[-1500:]}"
    )


def _prune_type_checking(node: ast.AST) -> list[ast.AST]:
    """All descendants of ``node``, excluding the subtree of any
    ``if TYPE_CHECKING:`` (or ``if typing.TYPE_CHECKING:``) block — an
    import there is annotation-only and never runs.
    """
    out: list[ast.AST] = []
    for child in ast.iter_child_nodes(node):
        if isinstance(child, ast.If):
            test = child.test
            is_type_checking = (
                isinstance(test, ast.Name) and test.id == "TYPE_CHECKING"
            ) or (isinstance(test, ast.Attribute) and test.attr == "TYPE_CHECKING")
            if is_type_checking:
                continue  # prune the whole guarded subtree
        out.append(child)
        out.extend(_prune_type_checking(child))
    return out


def test_claude_agent_sdk_imported_at_runtime_in_exactly_one_module() -> None:
    """ARCHITECTURE.md §12 claims the SDK is imported in exactly one
    module, lazily: ``core/drivers/_sdk.py``. Verified here by an AST
    scan of every file in ``src/d3bs`` for an actual (non-``TYPE_CHECKING``)
    ``import claude_agent_sdk`` / ``from claude_agent_sdk import ...``
    statement, at ANY nesting (a lazy, function-local import still
    counts as "imported at runtime" — only annotation-only imports under
    ``TYPE_CHECKING`` are excluded, since those never execute).

    ``core/stage_runner.py`` and ``core/handler_registry.py`` reference
    SDK types (``Message``, ``ResultMessage``, ``HookMatcher``) only
    under ``TYPE_CHECKING`` for annotations; at runtime they call
    ``core.drivers._sdk.require_claude_sdk()``, which does the one real
    import. If this test's file set ever grows, update it *and*
    ARCHITECTURE.md §12 together — the doc must always name the true list.
    """
    import d3bs

    root = Path(d3bs.__file__).parent
    hits: dict[str, list[int]] = {}
    for path in sorted(root.rglob("*.py")):
        tree = ast.parse(path.read_text(), filename=str(path))
        for node in _prune_type_checking(tree):
            names: list[str] = []
            if isinstance(node, ast.Import):
                names = [a.name for a in node.names]
            elif isinstance(node, ast.ImportFrom) and node.module:
                names = [node.module]
            if any(n == "claude_agent_sdk" or n.startswith("claude_agent_sdk.") for n in names):
                rel = str(path.relative_to(root))
                hits.setdefault(rel, []).append(getattr(node, "lineno", -1))

    assert set(hits) == {"core/drivers/_sdk.py"}, (
        "ARCHITECTURE.md §12 says the SDK is imported at runtime in "
        f"exactly core/drivers/_sdk.py; found it in: {sorted(hits)}. "
        "Update the code (keep it to one module) or update the doc + "
        "this test's expected set together."
    )
