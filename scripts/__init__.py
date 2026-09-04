"""Makes `scripts/` importable as `scripts.<module>` from `tests/unit/`
(e.g. `tests/unit/test_builder_eval.py` imports `scripts.builder_eval`).
Not a distributed package — `scripts/*.py` files remain standalone CLI
entrypoints run with `python scripts/<name>.py` / `uv run python
scripts/<name>.py`; this file exists only so pytest's import machinery
(which walks up from `tests/` to the repo root because `tests/__init__.py`
exists) can resolve the sibling `scripts` package the same way.
"""
