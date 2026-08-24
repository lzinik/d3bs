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
    tree = ast.parse(path.read_text(), filename=str(path))
    found: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            found.extend(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            if node.level > 0:
                # resolve relative imports against the package
                base = "d3bs.core.workflow" if node.level == 1 else "d3bs.core"
                found.append(f"{base}.{node.module or ''}".rstrip("."))
            elif node.module:
                found.append(node.module)
    return found


def test_ast_no_forbidden_imports_in_workflow_core() -> None:
    offenders: list[str] = []
    for path in sorted(WORKFLOW_DIR.glob("*.py")):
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


def test_subprocess_import_leaves_sdk_out_of_sys_modules() -> None:
    code = (
        "import sys; "
        "import d3bs.core.workflow; "
        "import d3bs.core.workflow.engine; "
        "import d3bs.core.workflow.builtin_actions; "
        "import d3bs.workflows; "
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
