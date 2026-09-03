"""Wire models for the web API.

The store returns plain dataclasses (``RunRow``/``ExecRow``); these are
their Pydantic renderings plus the small request bodies. ``doc`` is the
parsed run-snapshot document (``by_alias`` spelling: ``with``/``from``/
``if``) — clients never parse YAML or ``doc_json`` themselves.
"""

from __future__ import annotations

import json
from datetime import datetime
from typing import Any

from pydantic import BaseModel, Field

from ..core.workflow.store_protocol import ExecRow, RunRow


class RunSummary(BaseModel):
    run_id: str
    workflow_name: str
    status: str
    status_reason: str | None = None
    wake_at: datetime | None = None
    created_at: datetime
    updated_at: datetime
    #: An asyncio task is currently driving this run in the web process.
    live: bool = False
    #: Hosted metering: driven on the platform LLM credential.
    llm_managed: bool = False

    @classmethod
    def from_row(cls, row: RunRow, *, live: bool) -> RunSummary:
        return cls(
            run_id=row.run_id,
            workflow_name=row.workflow_name,
            status=row.status,
            status_reason=row.status_reason,
            wake_at=row.wake_at,
            created_at=row.created_at,
            updated_at=row.updated_at,
            live=live,
            llm_managed=row.llm_managed,
        )


class RunDetail(RunSummary):
    trigger: dict[str, Any] = Field(default_factory=dict)
    doc: dict[str, Any] = Field(default_factory=dict)
    #: DEPRECATED: always `{}`. Mirrored the legacy `edge_fires_json`
    #: column, dropped by migration 0007/v7 (Phase 2 follow-up) — fires
    #: are rows now (`WorkflowStore.edge_fire_counts`); kept on the wire
    #: model for one more release so an old client reading this field
    #: doesn't KeyError, rather than removing it outright.
    edge_fires: dict[str, int] = Field(default_factory=dict)
    counts: dict[str, int] = Field(default_factory=dict)

    @classmethod
    def from_row_detail(
        cls, row: RunRow, *, live: bool, counts: dict[str, int], redactor: Any | None = None
    ) -> RunDetail:
        # H5: `doc` is the stored TEMPLATE — ${secret:KEY}/${VAR}
        # references, never resolved values (the engine resolves those
        # per action leaf at bind time and never persists them). Safe
        # by construction, but scrub it and `status_reason` anyway as
        # belt-and-braces (same presentation-layer pattern as
        # `Execution.from_row`; stored values stay raw).
        doc = json.loads(row.doc_json)
        status_reason = row.status_reason
        if redactor is not None:
            doc, _ = redactor.scrub_payload(doc)
            if status_reason is not None:
                status_reason = redactor.scrub(status_reason).text
        summary = RunSummary.from_row(row, live=live).model_dump()
        summary["status_reason"] = status_reason
        return cls(
            **summary,
            trigger=row.trigger,
            doc=doc,
            counts=counts,
        )


class Execution(BaseModel):
    seq: int
    node_id: str
    node_kind: str
    attempt: int
    status: str
    wake_at: datetime | None = None
    started_at: datetime
    finished_at: datetime | None = None
    outputs: dict[str, Any] = Field(default_factory=dict)
    error: str | None = None
    token_usage: dict[str, Any] | None = None

    @classmethod
    def from_row(cls, row: ExecRow, *, redactor: Any | None = None) -> Execution:
        outputs = row.outputs
        error = row.error
        if redactor is not None:
            # Presentation-layer scrub: stored values stay raw (the
            # engine's $refs need them); what leaves over HTTP doesn't.
            outputs, _ = redactor.scrub_payload(outputs)
            if error is not None:
                error = redactor.scrub(error).text
        return cls(
            seq=row.seq,
            node_id=row.node_id,
            node_kind=row.node_kind,
            attempt=row.attempt,
            status=row.status,
            wake_at=row.wake_at,
            started_at=row.started_at,
            finished_at=row.finished_at,
            outputs=outputs,
            error=error,
            token_usage=row.token_usage,
        )


class TriggerRequest(BaseModel):
    inputs: dict[str, Any] = Field(default_factory=dict)


class TriggerResponse(BaseModel):
    run_id: str


class ResumeRequest(BaseModel):
    force: bool = False
