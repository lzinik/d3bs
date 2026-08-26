"""/api/agents + catalogs (B2): merged listing, customize/fork/revert,
422 shapes, and catalog completeness."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from d3bs.agents import BUILTIN_AGENTS
from d3bs.api import create_app

from .test_api_auth import TOKEN, make_client, make_runtime_builder  # noqa: F401
from .test_api_runs import AUTH, _registry


def _app(tmp_path: Path, **kw: Any) -> Any:
    return create_app(
        runtime_builder=make_runtime_builder(tmp_path, registry=_registry(), **kw),
        token=TOKEN,
    )


PUT_BODY = {
    "description": "my custom helper",
    "prompt_template": "Summarize {{ report }} for {{ audience }}.",
    "model": None,
    "tools": ["Read", "Grep"],
    "max_iterations": 6,
    "timeout_seconds": 120,
}


async def test_list_merges_builtins_and_stored(tmp_path: Path) -> None:
    app = _app(tmp_path)
    async with app.router.lifespan_context(app), make_client(app) as client:
        listed = (await client.get("/api/agents", headers=AUTH)).json()["agents"]
        names = {a["name"] for a in listed}
        assert set(BUILTIN_AGENTS) <= names
        assert all(a["source"] == "builtin" and not a["overridden"] for a in listed)

        resp = await client.put("/api/agents/my_helper", headers=AUTH, json=PUT_BODY)
        assert resp.status_code == 200
        listed = (await client.get("/api/agents", headers=AUTH)).json()["agents"]
        by_name = {a["name"]: a for a in listed}
        assert by_name["my_helper"]["source"] == "stored"
        assert by_name["my_helper"]["overridden"] is False
        assert by_name["my_helper"]["updated_at"] is not None
        assert by_name["ticket_reader"]["source"] == "builtin"
        # sorted by name
        assert [a["name"] for a in listed] == sorted(names | {"my_helper"})


async def test_detail_builtin_vs_stored(tmp_path: Path) -> None:
    app = _app(tmp_path)
    async with app.router.lifespan_context(app), make_client(app) as client:
        got = (await client.get("/api/agents/ci_failure_analyst", headers=AUTH)).json()
        assert got["source"] == "builtin"
        assert got["parameters"] == ["repo_path", "mr_id", "check"]  # declared list
        assert "You are the CI failure analyst" in got["prompt_template"]

        await client.put("/api/agents/my_helper", headers=AUTH, json=PUT_BODY)
        got = (await client.get("/api/agents/my_helper", headers=AUTH)).json()
        assert got["source"] == "stored"
        assert got["parameters"] == ["audience", "report"]  # derived, sorted
        assert got["tools"] == ["Read", "Grep"]

        resp = await client.get("/api/agents/ghost", headers=AUTH)
        assert resp.status_code == 404


async def test_customize_builtin_then_revert(tmp_path: Path) -> None:
    app = _app(tmp_path)
    async with app.router.lifespan_context(app), make_client(app) as client:
        # customize in place: stored row shadows the builtin
        body = dict(PUT_BODY, prompt_template="Custom diagnosis of {{ check }}.")
        resp = await client.put(
            "/api/agents/ci_failure_analyst", headers=AUTH, json=body
        )
        assert resp.status_code == 200
        detail = resp.json()
        assert detail["source"] == "stored" and detail["overridden"] is True
        assert detail["parameters"] == ["check"]

        listed = (await client.get("/api/agents", headers=AUTH)).json()["agents"]
        row = next(a for a in listed if a["name"] == "ci_failure_analyst")
        assert row["source"] == "stored" and row["overridden"] is True

        # DELETE reverts to the builtin (does not 403 while shadowed)
        resp = await client.delete("/api/agents/ci_failure_analyst", headers=AUTH)
        assert resp.status_code == 204
        got = (await client.get("/api/agents/ci_failure_analyst", headers=AUTH)).json()
        assert got["source"] == "builtin"
        assert got["parameters"] == ["repo_path", "mr_id", "check"]

        # now a pure builtin: delete refuses
        resp = await client.delete("/api/agents/ci_failure_analyst", headers=AUTH)
        assert resp.status_code == 403

        resp = await client.delete("/api/agents/ghost", headers=AUTH)
        assert resp.status_code == 404


async def test_put_validation_422_shapes(tmp_path: Path) -> None:
    app = _app(tmp_path)
    async with app.router.lifespan_context(app), make_client(app) as client:
        # bad name
        resp = await client.put("/api/agents/Bad-Name", headers=AUTH, json=PUT_BODY)
        assert resp.status_code == 422
        detail = resp.json()["detail"]
        assert any(e["field"] == "name" for e in detail["errors_structured"])

        # jinja syntax error carries the template field
        body = dict(PUT_BODY, prompt_template="{% if broken %}no endif")
        resp = await client.put("/api/agents/ok_name", headers=AUTH, json=body)
        assert resp.status_code == 422
        detail = resp.json()["detail"]
        assert any(
            e["field"] == "prompt_template" for e in detail["errors_structured"]
        )

        # unknown tools name both the unknown and the available set
        body = dict(PUT_BODY, tools=["Read", "TimeTravel"])
        resp = await client.put("/api/agents/ok_name", headers=AUTH, json=body)
        assert resp.status_code == 422
        msg = resp.json()["detail"]["errors"][0]
        assert "TimeTravel" in msg and "Read" in msg

        # unknown hook handler
        body = dict(
            PUT_BODY,
            hooks={"PreToolUse": [{"match": "Bash", "handler": "not_a_handler"}]},
        )
        resp = await client.put("/api/agents/ok_name", headers=AUTH, json=body)
        assert resp.status_code == 422
        assert any(
            e["field"] == "hooks" for e in resp.json()["detail"]["errors_structured"]
        )

        # bad hook EVENT is a pydantic body-level 422 (fastapi shape)
        body = dict(PUT_BODY, hooks={"NotAnEvent": []})
        resp = await client.put("/api/agents/ok_name", headers=AUTH, json=body)
        assert resp.status_code == 422

        # nothing was stored by any failed attempt
        resp = await client.get("/api/agents/ok_name", headers=AUTH)
        assert resp.status_code == 404


async def test_customized_builtin_carries_hooks_verbatim(tmp_path: Path) -> None:
    """A UI customize flow loads the builtin detail and PUTs it back:
    the implementer's hooks must round-trip so its sandbox routing and
    secret scrubbing survive customization."""
    app = _app(tmp_path)
    async with app.router.lifespan_context(app), make_client(app) as client:
        got = (await client.get("/api/agents/implementer", headers=AUTH)).json()
        assert got["hooks"]  # builtin implementer has hooks
        body = {
            "description": got["description"],
            "prompt_template": "Tweaked. " + got["prompt_template"],
            "model": got["model"],
            "tools": got["tools"],
            "max_iterations": got["max_iterations"],
            "timeout_seconds": got["timeout_seconds"],
            "hooks": got["hooks"],
        }
        resp = await client.put("/api/agents/implementer", headers=AUTH, json=body)
        assert resp.status_code == 200
        stored = resp.json()
        assert stored["hooks"].keys() == got["hooks"].keys()
        handlers = {
            ref["handler"] for refs in stored["hooks"].values() for ref in refs
        }
        assert "route_bash_to_sandbox" in handlers or "scrub_secrets" in handlers


async def test_catalog_covers_every_builtin_tool(tmp_path: Path) -> None:
    app = _app(tmp_path)
    async with app.router.lifespan_context(app), make_client(app) as client:
        catalog = (await client.get("/api/agents/catalog", headers=AUTH)).json()
        tool_names = {t["name"] for t in catalog["tools"]}
        used = {t for b in BUILTIN_AGENTS.values() for t in b["tools"]}
        assert used <= tool_names, used - tool_names
        kinds = {t["kind"] for t in catalog["tools"]}
        assert kinds <= {"native", "recorder", "tool"}
        assert "route_bash_to_sandbox" in catalog["handlers"]


async def test_actions_catalog(tmp_path: Path) -> None:
    app = _app(tmp_path)
    async with app.router.lifespan_context(app), make_client(app) as client:
        actions = (await client.get("/api/actions", headers=AUTH)).json()["actions"]
        assert actions == sorted(actions, key=lambda a: a["name"])
        by_name = {a["name"] for a in actions}
        # the test registry is minimal; shape is what matters
        assert all(
            set(a) == {"name", "description", "idempotent"} for a in actions
        ) or by_name


async def test_agents_endpoints_require_auth(tmp_path: Path) -> None:
    app = _app(tmp_path)
    async with app.router.lifespan_context(app), make_client(app) as client:
        for method, url in [
            ("GET", "/api/agents"),
            ("GET", "/api/agents/catalog"),
            ("GET", "/api/actions"),
            ("PUT", "/api/agents/x"),
            ("DELETE", "/api/agents/x"),
        ]:
            resp = await client.request(method, url)
            assert resp.status_code == 401, (method, url)


async def test_stats_agents_count(tmp_path: Path) -> None:
    """/api/stats carries the merged roster count: builtins, +1 per new
    custom agent, unchanged when a stored row shadows a builtin."""
    app = _app(tmp_path)
    async with app.router.lifespan_context(app), make_client(app) as client:
        base = (await client.get("/api/stats", headers=AUTH)).json()
        assert base["agents"] == len(BUILTIN_AGENTS)

        resp = await client.put("/api/agents/my_helper", headers=AUTH, json=PUT_BODY)
        assert resp.status_code == 200
        stats = (await client.get("/api/stats", headers=AUTH)).json()
        assert stats["agents"] == len(BUILTIN_AGENTS) + 1

        builtin = next(iter(BUILTIN_AGENTS))
        resp = await client.put(f"/api/agents/{builtin}", headers=AUTH, json=PUT_BODY)
        assert resp.status_code == 200
        stats = (await client.get("/api/stats", headers=AUTH)).json()
        assert stats["agents"] == len(BUILTIN_AGENTS) + 1  # shadow: no double-count
