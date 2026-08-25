"""LLM driver adapters.

The engine consumes the vendor-free ``StageRunner`` callable type
(`core.pipeline`); this package holds the concrete drivers behind it.
`build_driver` (added with the generic driver) dispatches on
``config.llm.provider``. This module must stay importable without the
`d3bs[claude]` extra.
"""
