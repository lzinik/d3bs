"""Tier-based soak harness for d3bs.

See ``docs/soak-methodology.md`` for the conceptual framework. Each
fixture under ``tests/soak/fixtures/`` is a self-contained, deterministic
exercise of the ``solve_ticket`` pipeline against a tarred-up sample
repo, canned providers, and a stage runner that bypasses real LLM calls.

Run with::

    pytest tests/soak/ -q
"""
