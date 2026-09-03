"""Web-mode /api/usage: endpoint shape + window validation."""

from __future__ import annotations

from pathlib import Path

from .test_api_auth import TOKEN, _state_dir, make_client, make_runtime_builder  # noqa: F401
from .test_api_runs import AUTH
from .test_api_workflows import _app


async def test_usage_endpoint_and_validation(tmp_path: Path) -> None:
    app = _app(tmp_path)
    async with app.router.lifespan_context(app), make_client(app) as client:
        store = app.state.runtime.store
        await store.create_run(
            run_id="u1", workflow_name="wf", doc_json="{}", trigger={}
        )
        seq = await store.begin_execution(
            run_id="u1", node_id="a", node_kind="agent", epoch=0
        )
        await store.complete_execution(
            "u1", seq, status="ok",
            token_usage={"input_tokens": 11, "output_tokens": 4,
                         "cache_read_input_tokens": 1},
            epoch=0,
        )

        body = (await client.get("/api/usage", headers=AUTH)).json()
        assert body["totals"]["input_tokens"] == 11
        assert body["totals"]["llm_calls"] == 1
        assert body["managed"]["input_tokens"] == 0  # web mode: no platform concept
        assert body["by_workflow"][0]["workflow"] == "wf"
        assert body["since"] < body["until"]

        # validation matrix
        assert (
            await client.get("/api/usage?since=garbage", headers=AUTH)
        ).status_code == 422
        assert (
            await client.get(
                "/api/usage?since=2026-01-01T00:00:00", headers=AUTH
            )
        ).status_code == 422  # naive timestamp
        assert (
            await client.get(
                "/api/usage?since=2024-01-01T00:00:00%2B00:00&until=2026-01-01T00:00:00%2B00:00",
                headers=AUTH,
            )
        ).status_code == 422  # > 366 days
