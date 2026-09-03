"""d3bs — stateful graph workflows for AI dev automation."""

from importlib.metadata import PackageNotFoundError, version

try:
    # Resolved from the installed distribution's metadata, which
    # `hatch-vcs` derives from the git tag at build time (see
    # `[tool.hatch.version]` in pyproject.toml) — never hardcoded here.
    __version__ = version("d3bs")
except PackageNotFoundError:  # pragma: no cover - unbuilt/uninstalled checkout
    __version__ = "unknown"
