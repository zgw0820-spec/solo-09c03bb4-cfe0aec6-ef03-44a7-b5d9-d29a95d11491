"""诊断端：结算（手动/超时/作废）后通知样例端停报，且结算不等待样例端响应。

通过 ASGI transport 走真实 FastAPI 路由；样例端用 MockTransport 替身，
记录 diag 发出的 trigger / stop-sr 请求。
"""

import asyncio
import json
import os
import time

import httpx

os.environ.setdefault("SAMPLE_URL", "http://sample")

from diag.app import build_app  # noqa: E402


def make_diag(recorded: list, stop_delay_s: float = 0.0):
    """构造诊断端 app，并把对样例端的 HTTP 调用替换为记录型替身。"""
    app = build_app()
    service = app.state.service

    async def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content) if request.content else {}
        recorded.append((request.method, request.url.path, body))
        if request.url.path == "/api/stop-sr" and stop_delay_s:
            await asyncio.sleep(stop_delay_s)
        return httpx.Response(200, json={"started": True, "ok": True, "stopped": True})

    service.http = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    return app


def bodies(recorded, path):
    return [b for m, p, b in recorded if p == path]


def test_trigger_carries_round_id_and_wait():
    async def main():
        recorded = []
        app = make_diag(recorded)
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app)) as client:
            r = await client.post(
                "http://diag/api/rounds",
                json={"wait_timeout_ms": 5000, "trigger_sample": True},
            )
            assert r.status_code == 200
            trig = bodies(recorded, "/api/trigger")
            assert len(trig) == 1
            assert trig[0]["round_id"] == r.json()["round_id"]
            assert trig[0]["wait_timeout_ms"] == 5000

    asyncio.run(main())


def test_manual_finalize_notifies_stop():
    async def main():
        recorded = []
        app = make_diag(recorded)
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app)) as client:
            r = await client.post("http://diag/api/rounds", json={"wait_timeout_ms": 5000})
            round_id = r.json()["round_id"]
            r = await client.post("http://diag/api/rounds/current/finalize")
            assert r.status_code == 200
            await asyncio.sleep(0.05)  # fire-and-forget 任务落盘
            stops = bodies(recorded, "/api/stop-sr")
            assert stops == [{"round_id": round_id}]
            assert "停报" in (r.json().get("stop_notice") or "")

    asyncio.run(main())


def test_timeout_finalize_notifies_stop():
    async def main():
        recorded = []
        app = make_diag(recorded)
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app)) as client:
            r = await client.post("http://diag/api/rounds", json={"wait_timeout_ms": 100})
            round_id = r.json()["round_id"]
            await asyncio.sleep(0.35)  # 超过等待时限，自动结算
            stops = bodies(recorded, "/api/stop-sr")
            assert stops == [{"round_id": round_id}]
            state = (await client.get("http://diag/api/state")).json()
            assert state["finalized"] and state["stop_notice"]

    asyncio.run(main())


def test_drop_stop_request_simulates_loss():
    async def main():
        recorded = []
        app = make_diag(recorded)
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app)) as client:
            r = await client.post(
                "http://diag/api/rounds",
                json={"wait_timeout_ms": 100, "drop_stop_request": True},
            )
            assert r.json()["drop_stop_request"] is True
            await asyncio.sleep(0.35)  # 到点自动结算
            assert bodies(recorded, "/api/stop-sr") == []  # 停报请求"丢失"
            # 打板请求仍携带本轮等待时长，样例端据此自停兜底
            trig = bodies(recorded, "/api/trigger")
            assert trig and trig[0]["wait_timeout_ms"] == 100
            state = (await client.get("http://diag/api/state")).json()
            assert "模拟停报丢失" in state["stop_notice"]

    asyncio.run(main())


def test_finalize_does_not_wait_for_sample_response():
    async def main():
        recorded = []
        app = make_diag(recorded, stop_delay_s=0.6)  # 样例端响应很慢
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app)) as client:
            await client.post("http://diag/api/rounds", json={"wait_timeout_ms": 5000})
            t0 = time.monotonic()
            r = await client.post("http://diag/api/rounds/current/finalize")
            elapsed = time.monotonic() - t0
            assert r.status_code == 200
            assert elapsed < 0.4  # 结算不等待样例端响应
            await asyncio.sleep(0.8)  # 后台通知最终仍会发出
            assert len(bodies(recorded, "/api/stop-sr")) == 1

    asyncio.run(main())


def test_superseded_round_gets_own_stop():
    async def main():
        recorded = []
        app = make_diag(recorded)
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app)) as client:
            r1 = await client.post("http://diag/api/rounds", json={"wait_timeout_ms": 5000})
            id1 = r1.json()["round_id"]
            r2 = await client.post("http://diag/api/rounds", json={"wait_timeout_ms": 5000})
            id2 = r2.json()["round_id"]
            await asyncio.sleep(0.05)
            # 旧轮作废时也按它自己的轮次号通知停报（样例端按号匹配，不误伤新轮）
            assert bodies(recorded, "/api/stop-sr") == [{"round_id": id1}]
            trigs = bodies(recorded, "/api/trigger")
            assert [t["round_id"] for t in trigs] == [id1, id2]

    asyncio.run(main())
