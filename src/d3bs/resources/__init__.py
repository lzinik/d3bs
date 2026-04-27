"""Package resource files bundled into the d3bs wheel.

Use ``importlib.resources`` to read these from a pipx-installed d3bs:

    from importlib.resources import files
    dockerfile = (files("d3bs.resources") / "Dockerfile.sandbox").read_text()

The repo-root copy at ``Dockerfile.sandbox`` and the bundled copy here
are kept in sync via ``d3bs init`` — the bundled copy is the source of
truth for installed users; the repo-root copy is what CI builds and what
contributors edit.
"""
