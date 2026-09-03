"""Phase 5 exit-criterion harness (June doc Iter-2, locally adapted).

Two isolated tenants run CONCURRENTLY across 1 `d3bs serve` + 2
`d3bs worker` processes on a scratch Postgres:

  C1  distinct projects: same workflow name per tenant, tenant-scoped
  C2  concurrent webhooks (signed per tenant; dedup + cross-tenant matrix)
  C3  credential isolation, proven by the access audit + recording fakes
  C4  per-tenant idempotency (queue) + locks (single resume wins)
  C5  API scoping + SSE through the LISTEN/NOTIFY relay
  C6  AI builder end-to-end: /api/builder/generate + /chat/stream drive
      the REAL per-tenant OpenAI-compatible driver against a scripted
      fake LLM endpoint (per-tenant sentinel keys asserted on the wire
      and in the serve:builder credential audit)

Adaptation (docs/hosted.md): synthetic HMAC-signed payloads + injected
recording provider fakes + a scripted fake LLM endpoint + the local
audit table stand in for real Jira/GitLab/LLM traffic and AWS Secrets
Manager access auditing.

Usage: D3BS_TEST_POSTGRES_DSN=postgresql://localhost/postgres \
       python scripts/phase5_exit.py
"""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import os
import signal
import subprocess
import sys
import uuid
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any
from urllib.parse import urlsplit, urlunsplit

import fake_llm  # sibling module (scripts/ is on sys.path for both entrypoints)
import httpx

PORT = 8899
BASE = f"http://127.0.0.1:{PORT}"

# The harness's fake LLM/embeddings endpoints are plain-HTTP loopback servers.
# Since PR #56 (outbound URL policy) tenant-supplied base URLs are rejected unless
# the operator allows http:// and the loopback host explicitly; the serve/worker
# children inherit these from os.environ. Real deployments never set them.
os.environ.setdefault("D3BS_EGRESS_ALLOW_HTTP", "1")
os.environ.setdefault("D3BS_EGRESS_ALLOW_HOSTS", "127.0.0.1,localhost")

SECRETS = {"acme": "hook-acme-secret-0123456789", "globex": "hook-globex-secret-01234"}
SENTINELS = {"acme": "tok-acme-sentinel-0123456789", "globex": "tok-globex-sentinel-0123"}
#: Per-tenant llm.api_key sentinels the fake LLM must see (and no other).
LLM_KEYS = {"acme": "fake-acme-0123456789", "globex": "fake-globex-0123456789"}

#: The IR the fake LLM records via `record_workflow_graph` — valid against the
#: serve process's REAL builtin catalogs (ci_failure_analyst / repo.check_mr).
BUILDER_IR: dict[str, Any] = {
    "name": "pr_watch",
    "description": "watch a PR and diagnose CI failures",
    "trigger_inputs": {"repo_path": "!required", "mr_id": "!required"},
    "nodes": [
        {
            "id": "check",
            "kind": "action",
            "action": "repo.check_mr",
            "params": {"repo_path": "$trigger.repo_path", "mr_id": "$trigger.mr_id"},
        },
        {
            "id": "diagnose",
            "kind": "agent",
            "agent": "ci_failure_analyst",
            "params": {
                "repo_path": "$trigger.repo_path",
                "mr_id": "$trigger.mr_id",
                "check": "$nodes.check.outputs.ci_status",
            },
        },
        {"id": "wait", "kind": "timer", "duration": "15m"},
    ],
    "edges": [
        {
            "from": "check",
            "to": "diagnose",
            "if": "$nodes.check.outputs.ci_status | default('') == 'failed'",
        },
        {"from": "check", "to": "done"},
        {"from": "check", "to": "wait"},
        {"from": "wait", "to": "check"},
    ],
}

#: One scripted copilot canvas edit for the chat/stream leg.
CHAT_ADD_NODE = ("add_node", {"id": "wait", "kind": "timer", "duration": "5m"})

#: The document the copilot edits (uses only builtin catalog names).
CHAT_DOC: dict[str, Any] = {
    "workflow": "wf",
    "description": "d",
    "trigger": {"type": "manual", "inputs": {"mr_id": "!required"}},
    "limits": {"max_node_executions": 20, "max_duration": "2h", "max_llm_calls": 5},
    "nodes": [
        {
            "id": "check",
            "type": "action",
            "action": "repo.check_mr",
            "with": {"mr_id": "$trigger.mr_id"},
        },
    ],
    "edges": [{"from": "check", "to": "done"}],
}

WF_YAML = """\
workflow: pr_triage
trigger:
  type: webhook
  provider: github
  events: ["pull_request.opened"]
  map:
    repo_path: $payload.repository.full_name
    mr_id: $payload.pull_request.number
  inputs:
    repo_path: "!required"
    mr_id: "!required"
nodes:
  - id: check
    type: action
    action: repo.check_mr
    with:
      repo_host: github.com
      repo_path: $trigger.repo_path
      mr_id: $trigger.mr_id
edges:
  - from: check
    to: done
limits:
  max_node_executions: 10
  max_duration: 1h
  max_llm_calls: 5
"""

WF_PARKY = """\
workflow: parky
nodes:
  - id: check
    type: action
    action: repo.check_mr
    with:
      repo_host: github.com
      repo_path: acme/web
      mr_id: "1"
  - id: nap
    type: timer
    duration: 45s
  - id: check2
    type: action
    action: repo.check_mr
    with:
      repo_host: github.com
      repo_path: acme/web
      mr_id: "1"
edges:
  - from: check
    to: nap
  - from: nap
    to: check2
  - from: check2
    to: done
limits:
  max_node_executions: 20
  max_duration: 1h
  max_llm_calls: 5
"""

RESULTS: list[tuple[str, bool, str]] = []


def check(name: str, ok: bool, detail: str = "") -> None:
    RESULTS.append((name, ok, detail))
    mark = "PASS" if ok else "FAIL"
    print(f"  [{mark}] {name}" + (f" — {detail}" if detail and not ok else ""))


def sign(body: dict[str, Any], secret: str, delivery: str) -> tuple[bytes, dict[str, str]]:
    raw = json.dumps(body).encode()
    sig = hmac.new(secret.encode(), raw, hashlib.sha256).hexdigest()
    return raw, {
        "X-Hub-Signature-256": f"sha256={sig}",
        "X-GitHub-Event": "pull_request",
        "X-GitHub-Delivery": delivery,
        "Content-Type": "application/json",
    }


def run_cli(env: dict[str, str], *args: str) -> str:
    proc = subprocess.run(
        [sys.executable, "-m", "d3bs", *args],
        env=env, capture_output=True, text=True, timeout=60,
    )
    if proc.returncode != 0:
        raise RuntimeError(f"cli {args} failed: {proc.stdout} {proc.stderr}")
    return proc.stdout


async def main() -> int:
    admin = os.environ.get("D3BS_TEST_POSTGRES_DSN")
    if not admin:
        print("D3BS_TEST_POSTGRES_DSN required (admin DSN)")
        return 2
    import asyncpg
    from cryptography.fernet import Fernet

    dbname = f"d3bs_exit_{uuid.uuid4().hex[:8]}"
    conn = await asyncpg.connect(admin)
    await conn.execute(f'CREATE DATABASE "{dbname}"')
    await conn.close()
    parts = urlsplit(admin)
    dsn = urlunsplit((parts.scheme, parts.netloc, f"/{dbname}", parts.query, ""))

    tmpdir = TemporaryDirectory(prefix="d3bs-exit-")
    calls_log = Path(tmpdir.name) / "calls.jsonl"
    env = {
        **os.environ,
        "D3BS_DATABASE_URL": dsn,
        "D3BS_MASTER_KEY": Fernet.generate_key().decode(),
        "D3BS_FAKE_PROVIDERS": "1",
        "D3BS_FAKE_PROVIDERS_LOG": str(calls_log),
        "D3BS_TENANT_RUN_ROOT": str(Path(tmpdir.name) / "tenants"),
    }
    # The scripted LLM endpoint the serve process's real driver will call;
    # started before provisioning so cred-set can point llm.base_url at it.
    fake = fake_llm.FakeOpenAIServer(
        graph_ir=BUILDER_IR, chat_tool_call=CHAT_ADD_NODE, final_text="Done."
    )
    fake.start()
    procs: list[subprocess.Popen[bytes]] = []
    pool: Any = None
    try:
        # ---- provision via the admin CLI (fidelity: the operator path)
        print("== provisioning tenants via d3bs tenant CLI ==")
        keys: dict[str, str] = {}
        hooks: dict[str, str] = {}
        for tenant in ("acme", "globex"):
            out = run_cli(env, "tenant", "create", tenant, "--name", tenant.title())
            for line in out.splitlines():
                if line.startswith("webhook token:"):
                    hooks[tenant] = line.split(":", 1)[1].strip()
                if line.startswith("API key"):
                    keys[tenant] = line.split(":", 1)[1].strip()
            for key, value in (
                ("webhook.github.secret", SECRETS[tenant]),
                ("github.token", SENTINELS[tenant]),
                ("llm.provider", "openai-compatible"),
                ("llm.base_url", fake.base_url),
                ("llm.api_key", LLM_KEYS[tenant]),
                ("llm.model", "fake-model"),
            ):
                run_cli(
                    {**env, "CRED_VALUE": value},
                    "tenant", "cred-set", tenant, key, "--value-env", "CRED_VALUE",
                )
        auth = {t: {"Authorization": f"Bearer {keys[t]}"} for t in keys}

        # ---- topology: 1 serve + 2 workers
        print("== starting 1 serve + 2 workers ==")
        procs.append(subprocess.Popen(
            [sys.executable, "-m", "d3bs", "serve", "--port", str(PORT)],
            env=env, stdout=subprocess.DEVNULL, stderr=subprocess.STDOUT,
        ))
        for _ in range(2):
            procs.append(subprocess.Popen(
                [sys.executable, "-m", "d3bs", "worker",
                 "--tick-seconds", "0.3", "--lease-seconds", "10",
                 "--heartbeat-seconds", "2", "--grace-seconds", "2"],
                env=env, stdout=subprocess.DEVNULL, stderr=subprocess.STDOUT,
            ))
        async with httpx.AsyncClient(base_url=BASE, timeout=10) as client:
            for _ in range(100):
                try:
                    if (await client.get("/api/health")).status_code == 200:
                        break
                except httpx.TransportError:
                    pass
                await asyncio.sleep(0.2)
            else:
                raise RuntimeError("serve never came up")

            pool = await asyncpg.connect(dsn)

            # ---- C1: same workflow name per tenant, distinct content
            print("== C1: distinct projects / tenant-scoped catalog ==")
            for tenant, repo in (("acme", "acme/web"), ("globex", "globex/api")):
                resp = await client.put(
                    "/api/workflows/pr_triage",
                    headers=auth[tenant],
                    json={"yaml": WF_YAML + f"# project: {repo}\n"},
                )
                assert resp.status_code == 200, resp.text
            a = (await client.get("/api/workflows/pr_triage", headers=auth["acme"])).json()
            g = (await client.get("/api/workflows/pr_triage", headers=auth["globex"])).json()
            check("same name, tenant-scoped docs",
                  "# project: acme/web" in a["yaml"]
                  and "# project: globex/api" in g["yaml"])
            check("webhook_url per tenant",
                  a["webhook_url"] == f"/webhooks/github/{hooks['acme']}"
                  and g["webhook_url"] == f"/webhooks/github/{hooks['globex']}")

            # ---- C2: concurrent signed webhooks + the dedup matrix
            print("== C2: concurrent webhooks ==")
            def delivery(tenant: str, i: int) -> tuple[str, bytes, dict[str, str]]:
                body = {
                    "action": "opened",
                    "pull_request": {"number": i},
                    "repository": {"full_name": f"{tenant}/repo{i}"},
                }
                raw, headers = sign(body, SECRETS[tenant], f"dl-{tenant}-{i}")
                return f"/webhooks/github/{hooks[tenant]}", raw, headers

            posts = []
            for i in range(4):
                for tenant in ("acme", "globex"):
                    url, raw, headers = delivery(tenant, i)
                    posts.append(client.post(url, content=raw, headers=headers))
            responses = await asyncio.gather(*posts)
            check("8 interleaved deliveries queued",
                  all(r.status_code == 200 for r in responses),
                  str([r.status_code for r in responses]))

            # intra-tenant duplicate → 409
            url, raw, headers = delivery("acme", 0)
            dup = await client.post(url, content=raw, headers=headers)
            check("intra-tenant duplicate 409", dup.status_code == 409)

            # SAME delivery id to both tenants → both accepted
            shared_body = {"action": "opened", "pull_request": {"number": 99},
                           "repository": {"full_name": "shared/repo"}}
            r1 = await client.post(
                f"/webhooks/github/{hooks['acme']}",
                content=sign(shared_body, SECRETS["acme"], "dl-shared")[0],
                headers=sign(shared_body, SECRETS["acme"], "dl-shared")[1])
            r2 = await client.post(
                f"/webhooks/github/{hooks['globex']}",
                content=sign(shared_body, SECRETS["globex"], "dl-shared")[0],
                headers=sign(shared_body, SECRETS["globex"], "dl-shared")[1])
            check("same delivery id, two tenants: both run (per-tenant idempotency)",
                  r1.status_code == 200 and r2.status_code == 200)

            # acme-signed payload to globex's endpoint → 401
            raw, headers = sign(shared_body, SECRETS["acme"], "dl-cross")
            cross = await client.post(
                f"/webhooks/github/{hooks['globex']}", content=raw, headers=headers)
            check("cross-signed delivery rejected 401", cross.status_code == 401)

            # provider with no stored secret → 401, fail-secure, no HMAC —
            # and, since Phase 1 (M7), NO audit row: the signature-secret
            # lookup on this route runs unaudited on every unauthenticated
            # POST (hit or miss) precisely so a miss storm can't fill
            # credential_access_audit for free. Only a verified success
            # writes one (see the C3 section below).
            raw, headers = sign(shared_body, "irrelevant", "dl-nosecret")
            nosec = await client.post(
                f"/webhooks/gitlab/{hooks['acme']}", content=raw, headers=headers)
            unaudited_miss = await pool.fetchval(
                "SELECT COUNT(*) FROM credential_access_audit"
                " WHERE tenant_id='acme' AND key='webhook.gitlab.secret'")
            check("missing secret: 401, fail-secure, no HMAC, no audit row (M7)",
                  nosec.status_code == 401 and int(unaudited_miss) == 0)

            # ---- C3: all runs done across BOTH workers; audit isolation
            print("== C3: drive to done; credential isolation ==")
            async def wait_runs(tenant: str, expect: int) -> list[dict[str, Any]]:
                for _ in range(200):
                    runs = (await client.get(
                        "/api/runs?limit=50", headers=auth[tenant])).json()["runs"]
                    done = [r for r in runs if r["status"] == "done"]
                    if len(done) >= expect:
                        return done
                    await asyncio.sleep(0.3)
                raise RuntimeError(f"{tenant} runs never finished: {runs}")

            acme_runs = await wait_runs("acme", 5)   # 4 + shared
            await wait_runs("globex", 5)
            check("all webhook runs done (5 per tenant)", True)

            owners = await pool.fetch(
                "SELECT DISTINCT claimed_by FROM queue_events WHERE status='done'")
            check("both workers claimed events", len(owners) >= 2,
                  str([o["claimed_by"] for o in owners]))

            bad_audit = await pool.fetch(
                """
                SELECT a.audit_id FROM credential_access_audit a
                JOIN workflow_runs r ON r.run_id = a.run_id
                WHERE a.run_id IS NOT NULL AND a.tenant_id != r.tenant_id
                """)
            check("audit: zero cross-tenant resolves tied to runs", not bad_audit)

            calls = [json.loads(line) for line in calls_log.read_text().splitlines()]
            mismatch = [c for c in calls if c["token"] != SENTINELS.get(c["tenant"])]
            check("fakes: every provider call used its tenant's sentinel token",
                  bool(calls) and not mismatch,
                  f"{len(calls)} calls, {len(mismatch)} mismatched")

            # ---- C4: queue idempotency accounting + resume lock
            print("== C4: per-tenant idempotency + locks ==")
            rows = await pool.fetch(
                "SELECT tenant_id, event_id, attempts, status FROM queue_events")
            # M6: the idempotency key is sha256(raw_body):{workflow}, not
            # the (unsigned) delivery-id header the "dl-shared" literal
            # used to end up in verbatim. The "same delivery id, two
            # tenants" send above posted BYTE-IDENTICAL `shared_body` to
            # both acme and globex, against the same-named "pr_triage"
            # workflow each registered in C1 — so both rows now share the
            # exact same event_id; tenant_id (the other half of the
            # queue's real (tenant_id, event_id) uniqueness) is what
            # still tells them apart. Compute the expected id the same
            # way the route does, from the exact bytes `sign()` produced.
            shared_event_id = (
                hashlib.sha256(json.dumps(shared_body).encode()).hexdigest()
                + ":pr_triage"
            )
            shared_rows = [r for r in rows if r["event_id"] == shared_event_id]
            check("cross-tenant duplicate ran once EACH",
                  len(shared_rows) == 2
                  and {r["tenant_id"] for r in shared_rows} == {"acme", "globex"})
            check("every done event exactly one attempt",
                  all(r["attempts"] == 1 for r in rows if r["status"] == "done"))

            resp = await client.put(
                "/api/workflows/parky", headers=auth["acme"], json={"yaml": WF_PARKY})
            assert resp.status_code == 200, resp.text
            resp = await client.post(
                "/api/workflows/parky/trigger", headers=auth["acme"], json={})
            run_id = resp.json()["run_id"]
            for _ in range(100):
                run = (await client.get(f"/api/runs/{run_id}", headers=auth["acme"])).json()
                if run["status"] == "parked" and run.get("wake_at"):
                    break
                await asyncio.sleep(0.3)
            assert run["status"] == "parked", run

            two = await asyncio.gather(
                client.post(f"/api/runs/{run_id}/resume", headers=auth["acme"],
                            json={"force": True}),
                client.post(f"/api/runs/{run_id}/resume", headers=auth["acme"],
                            json={"force": True}),
            )
            for _ in range(200):
                run = (await client.get(f"/api/runs/{run_id}", headers=auth["acme"])).json()
                if run["status"] == "done":
                    break
                await asyncio.sleep(0.3)
            execs = (await client.get(
                f"/api/runs/{run_id}/executions", headers=auth["acme"])).json()["executions"]
            timeline = [(e["node_id"], e["status"]) for e in execs]
            check("two concurrent resumes: exactly one drive (no duplicate nodes)",
                  run["status"] == "done"
                  and timeline == [("check", "ok"), ("nap", "ok"), ("check2", "ok")],
                  f"{[r.status_code for r in two]} {timeline}")

            # ---- C5: API scoping + SSE via the relay
            print("== C5: scoping + SSE ==")
            target = acme_runs[0]["run_id"]
            denied = []
            for path in (f"/api/runs/{target}", f"/api/runs/{target}/executions",
                         f"/api/runs/{target}/channels", f"/api/runs/{target}/events"):
                denied.append((await client.get(path, headers=auth["globex"])).status_code)
            denied.append((await client.post(
                f"/api/runs/{target}/resume", headers=auth["globex"])).status_code)
            check("cross-tenant access 404 everywhere", all(c == 404 for c in denied),
                  str(denied))
            a_total = (await client.get("/api/stats", headers=auth["acme"])).json()["total"]
            g_total = (await client.get("/api/stats", headers=auth["globex"])).json()["total"]
            check("stats scoped per tenant", a_total == 6 and g_total == 5,
                  f"acme={a_total} globex={g_total}")

            # live SSE through the relay: trigger another parky run and
            # watch worker-driven frames arrive at serve
            resp = await client.post(
                "/api/workflows/parky/trigger", headers=auth["acme"], json={})
            sse_run = resp.json()["run_id"]
            frames: list[dict[str, Any]] = []
            raw_bytes = b""
            async with client.stream(
                "GET", f"/api/runs/{sse_run}/events", headers=auth["acme"],
                timeout=30,
            ) as stream:
                async for line in stream.aiter_lines():
                    raw_bytes += line.encode() + b"\n"
                    if line.startswith("data: "):
                        frames.append(json.loads(line[6:]))
                    if any(f.get("event") == "run.parked" for f in frames):
                        break
            worker_frames = [f for f in frames if f.get("event", "").startswith("node.")]
            check("SSE relayed worker events to serve",
                  any(f.get("node") == "check" for f in worker_frames), str(frames[-3:]))
            check("SSE frames all belong to the tenant's run",
                  all(f.get("run_id") in (None, sse_run) or "run" in f for f in frames))
            leaked = [s for s in SENTINELS.values() if s.encode() in raw_bytes]
            check("no sentinel token in raw SSE bytes", not leaked, str(leaked))

            # ---- C6: AI builder end-to-end (real serve process + driver,
            # scripted fake LLM). generate under acme; copilot chat under
            # globex; key isolation proven on the wire AND in the audit.
            print("== C6: AI builder through the real serve + fake LLM ==")

            async def audit_mark() -> int:
                return int(await pool.fetchval(
                    "SELECT COALESCE(MAX(audit_id), 0) FROM credential_access_audit"))

            async def builder_audit_since(mark: int) -> list[Any]:
                return await pool.fetch(
                    "SELECT tenant_id, key, found FROM credential_access_audit"
                    " WHERE accessor = 'serve:builder' AND audit_id > $1", mark)

            def llm_key_hit(rows: list[Any], tenant: str) -> bool:
                return any(
                    r["tenant_id"] == tenant and r["key"] == "llm.api_key" and r["found"]
                    for r in rows)

            mark = await audit_mark()
            n_calls = len(fake.calls)
            gen = (await client.post(
                "/api/builder/generate", headers=auth["acme"],
                json={"description": "watch a PR and diagnose CI failures"},
                timeout=60)).json()
            gen_calls = list(fake.calls[n_calls:])
            gen_audit = await builder_audit_since(mark)
            check("builder generate ok on the real driver (no repair rounds)",
                  gen.get("ok") is True and gen.get("name_suggestion") == "pr_watch"
                  and gen.get("repair_rounds") == 0 and not gen.get("errors"),
                  str({k: gen.get(k) for k in ("ok", "errors", "repair_rounds", "detail")}))

            name = gen.get("name_suggestion") or "pr_watch"
            put = await client.put(
                f"/api/workflows/{name}", headers=auth["acme"],
                json={"yaml": gen.get("yaml") or ""})
            fence = await client.get(f"/api/workflows/{name}", headers=auth["globex"])
            check("generated yaml stored under acme; 404 across the fence",
                  put.status_code == 200 and fence.status_code == 404,
                  f"put={put.status_code} cross-read={fence.status_code}")

            mark = await audit_mark()
            n_calls = len(fake.calls)
            chat_frames: list[tuple[str, dict[str, Any]]] = []
            chat_event = ""
            async with client.stream(
                "POST", "/api/builder/chat/stream", headers=auth["globex"],
                json={"messages": [{"role": "user", "content": "add a 5 minute timer"}],
                      "doc": CHAT_DOC},
                timeout=60,
            ) as stream:
                async for line in stream.aiter_lines():
                    if line.startswith("event: "):
                        chat_event = line[len("event: "):].strip()
                    elif line.startswith("data: "):
                        chat_frames.append((chat_event, json.loads(line[len("data: "):])))
                        if chat_event in ("result", "error"):
                            break
            chat_calls = list(fake.calls[n_calls:])
            chat_audit = await builder_audit_since(mark)
            kinds = [k for k, _ in chat_frames]
            outcome = chat_frames[-1][1] if chat_frames else {}
            check("chat/stream: mutation frame(s) then the result frame",
                  bool(kinds) and kinds[-1] == "result" and "mutation" in kinds[:-1]
                  and outcome.get("changed") is True
                  and outcome.get("mutations") == [
                      {"tool": "add_node", "summary": "added timer node wait"}],
                  f"{kinds} {outcome.get('mutations') or outcome}")

            acme_bearer = f"Bearer {LLM_KEYS['acme']}"
            globex_bearer = f"Bearer {LLM_KEYS['globex']}"
            check("fake LLM: acme's generate used acme's sentinel key on every call",
                  len(gen_calls) >= 2
                  and all(c.authorization == acme_bearer for c in gen_calls),
                  str([(c.kind, c.authorization) for c in gen_calls]))
            check("fake LLM: globex's chat used globex's key; no cross-tenant key ever",
                  len(chat_calls) >= 2
                  and all(c.authorization == globex_bearer for c in chat_calls)
                  and {c.authorization for c in fake.calls}
                  <= {acme_bearer, globex_bearer},
                  str([(c.kind, c.authorization) for c in fake.calls]))

            check("audit: acme's builder call resolved ONLY acme creds (serve:builder)",
                  bool(gen_audit)
                  and {r["tenant_id"] for r in gen_audit} == {"acme"}
                  and llm_key_hit(gen_audit, "acme"),
                  str([(r["tenant_id"], r["key"]) for r in gen_audit]))
            check("audit: globex's chat turn resolved ONLY globex creds (serve:builder)",
                  bool(chat_audit)
                  and {r["tenant_id"] for r in chat_audit} == {"globex"}
                  and llm_key_hit(chat_audit, "globex"),
                  str([(r["tenant_id"], r["key"]) for r in chat_audit]))

        print()
        failed = [r for r in RESULTS if not r[1]]
        print(f"== {len(RESULTS) - len(failed)}/{len(RESULTS)} checks passed ==")
        print("Adaptation: synthetic signed payloads + recording fakes + a scripted")
        print("fake LLM endpoint + the local credential_access_audit stand in for")
        print("real provider/LLM traffic and AWS Secrets Manager auditing")
        print("(see docs/hosted.md).")
        return 1 if failed else 0
    finally:
        with contextlib_suppress():
            fake.stop()
        for proc in procs:
            with contextlib_suppress():
                proc.send_signal(signal.SIGTERM)
        for proc in procs:
            with contextlib_suppress():
                proc.wait(timeout=15)
        if pool is not None:
            await pool.close()
        conn = await asyncpg.connect(admin)
        await conn.execute(f'DROP DATABASE IF EXISTS "{dbname}" WITH (FORCE)')
        await conn.close()
        tmpdir.cleanup()


class contextlib_suppress:
    def __enter__(self) -> None:
        return None

    def __exit__(self, *exc: object) -> bool:
        return True


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
