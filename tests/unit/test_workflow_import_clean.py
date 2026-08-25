"""The vendor-neutrality invariant, enforced.

``core/workflow/`` is the engine core: it must not import
``claude_agent_sdk`` — directly or through the two modules that do
(``core.stage_runner``, ``core.tool_server``). Agent execution enters
through the injected ``StageRunner`` callable; the Claude driver is
wired only in ``d3bs.workflow_runtime``.

Two layers of enforcement: an AST scan of every workflow-core file for
forbidden import statements, and a subprocess import proving the package
loads without pulling the SDK into ``sys.modules``.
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
)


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


def test_no_module_level_sdk_import_in_entry_chain() -> None:
    """The whole CLI/runtime chain must import without the claude extra.

    Module-level scan only — these modules legitimately import the SDK
    lazily inside functions (the driver layer), unlike core/workflow which
    stays strict-anywhere.
    """
    import d3bs

    root = Path(d3bs.__file__).parent
    modules = [
        root / "cli.py",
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
