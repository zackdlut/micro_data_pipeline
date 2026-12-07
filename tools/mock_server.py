"""Chaos-capable mock HTTP + WebSocket server for demos and tests.

    python tools/mock_server.py --port 8080 --items 500 --fail-rate 0.3 --ws-drop-every 25

HTTP  GET /items?cursor=<n>&limit=<k>
      -> {"items": [{"id": n+1, ...}, ...], "next_cursor": "<last id>", "has_more": bool}
      --fail-rate     fraction of requests answered with 429 (Retry-After) or 503
      --malformed-rate fraction of requests answered with a non-JSON body
      --grow-per-sec  append new items over time (cursor-based tailing)
WS    GET /ws  (optionally send {"action": "subscribe", "topic": "t"} first)
      -> pushes {"topic": "t", "seq": n, "price": ...}; seq is global across connections
      --ws-drop-every  close the TCP connection abruptly after N messages (flash disconnect)
      --ws-malformed-rate fraction of frames that are not JSON
      --ws-ignore-close never read client frames (close handshakes are left unanswered)
GET /stats -> counters (requests, failures, ws connections, ...)
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import random
import time
from collections.abc import AsyncIterator
from dataclasses import dataclass, field

from aiohttp import WSMsgType, web


@dataclass
class MockState:
    items: int = 100
    page_size: int = 20
    fail_rate: float = 0.0
    malformed_rate: float = 0.0
    retry_after: float = 0.05
    grow_per_sec: float = 0.0
    ws_rate: float = 200.0
    ws_drop_every: int = 0
    ws_malformed_rate: float = 0.0
    ws_ignore_close: bool = False
    seed: int | None = None
    started: float = field(default_factory=time.monotonic)
    requests: int = 0
    failures: int = 0
    malformed: int = 0
    ws_connections: int = 0
    ws_seq: int = 0
    ws_malformed: int = 0

    def __post_init__(self) -> None:
        self.rng = random.Random(self.seed)

    def total_items(self) -> int:
        return self.items + int(self.grow_per_sec * (time.monotonic() - self.started))

    def stats(self) -> dict:
        return {k: getattr(self, k) for k in ("requests", "failures", "malformed", "ws_connections", "ws_seq",
                                               "ws_malformed")} | {"total_items": self.total_items()}


STATE = web.AppKey("state", MockState)


async def items_handler(request: web.Request) -> web.StreamResponse:
    st = request.app[STATE]
    st.requests += 1
    roll = st.rng.random()
    if roll < st.fail_rate:
        st.failures += 1
        if st.rng.random() < 0.5:
            return web.json_response({"error": "rate limited"}, status=429,
                                     headers={"Retry-After": str(st.retry_after)})
        return web.json_response({"error": "service unavailable"}, status=503)
    if st.rng.random() < st.malformed_rate:
        st.malformed += 1
        return web.Response(text="<html>502 Bad Gateway</html>", content_type="text/html")
    try:
        cursor = int(request.query.get("cursor") or 0)
        limit = int(request.query.get("limit") or st.page_size)
    except ValueError:
        return web.json_response({"error": "bad cursor"}, status=400)
    total = st.total_items()
    end = min(total, cursor + limit)
    items = [{"id": i, "name": f"item-{i}", "value": round(i * 1.5, 2), "status": "active" if i % 3 else "inactive"}
             for i in range(cursor + 1, end + 1)]
    return web.json_response({"items": items, "next_cursor": str(max(end, cursor)), "has_more": end < total})


async def _read_client(ws: web.WebSocketResponse, sub: dict[str, str], subscribed: asyncio.Event) -> None:
    """Consume client frames: picks up subscribe messages and answers close frames
    (aiohttp autoclose) so the client's close handshake completes."""
    async for msg in ws:
        if msg.type == WSMsgType.TEXT:
            with contextlib.suppress(ValueError, TypeError, AttributeError):
                sub["topic"] = str(json.loads(msg.data).get("topic", sub["topic"]))
                subscribed.set()


async def ws_handler(request: web.Request) -> web.StreamResponse:
    st = request.app[STATE]
    ws = web.WebSocketResponse()
    await ws.prepare(request)
    st.ws_connections += 1
    sub = {"topic": "default"}
    subscribed = asyncio.Event()
    reader = None if st.ws_ignore_close else asyncio.create_task(_read_client(ws, sub, subscribed))
    if reader is not None:
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(subscribed.wait(), 0.2)  # subscribing is optional
    sent = 0
    interval = 1 / st.ws_rate if st.ws_rate else 0
    try:
        while not ws.closed and not (reader is not None and reader.done()):
            if st.ws_drop_every and sent >= st.ws_drop_every:
                assert request.transport is not None
                request.transport.close()  # no close frame: the client sees an abrupt disconnect
                break
            if st.ws_malformed_rate and st.rng.random() < st.ws_malformed_rate:
                st.ws_malformed += 1
                await ws.send_str("{not json")
            else:
                st.ws_seq += 1
                await ws.send_json({"topic": sub["topic"], "seq": st.ws_seq, "price": round(100 + st.rng.gauss(0, 2), 2),
                                    "ts": time.time()})
            sent += 1
            await asyncio.sleep(interval)
    except (ConnectionResetError, RuntimeError):
        pass
    finally:
        if reader is not None:
            reader.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await reader
    return ws


async def stats_handler(request: web.Request) -> web.StreamResponse:
    return web.json_response(request.app[STATE].stats())


def create_app(**options) -> web.Application:
    app = web.Application()
    app[STATE] = MockState(**options)
    app.router.add_get("/items", items_handler)
    app.router.add_get("/ws", ws_handler)
    app.router.add_get("/stats", stats_handler)
    return app


@contextlib.asynccontextmanager
async def serve(host: str = "127.0.0.1", port: int = 0, **options) -> AsyncIterator[tuple[str, MockState]]:
    """Run the server on the current event loop: ``async with serve(fail_rate=.3) as (url, state)``."""
    app = create_app(**options)
    runner = web.AppRunner(app, shutdown_timeout=2.0)
    await runner.setup()
    site = web.TCPSite(runner, host, port)
    await site.start()
    sockets = site._server.sockets if site._server else []  # type: ignore[union-attr]
    actual_port = sockets[0].getsockname()[1] if sockets else port
    try:
        yield f"http://{host}:{actual_port}", app[STATE]
    finally:
        await runner.cleanup()


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=8080, help="0 = pick a free port")
    p.add_argument("--items", type=int, default=100)
    p.add_argument("--page-size", type=int, default=20)
    p.add_argument("--fail-rate", type=float, default=0.0)
    p.add_argument("--malformed-rate", type=float, default=0.0)
    p.add_argument("--retry-after", type=float, default=0.05)
    p.add_argument("--grow-per-sec", type=float, default=0.0)
    p.add_argument("--ws-rate", type=float, default=200.0, help="messages per second per connection")
    p.add_argument("--ws-drop-every", type=int, default=0)
    p.add_argument("--ws-malformed-rate", type=float, default=0.0)
    p.add_argument("--ws-ignore-close", action="store_true")
    p.add_argument("--seed", type=int)
    a = p.parse_args()
    options = dict(items=a.items, page_size=a.page_size, fail_rate=a.fail_rate, malformed_rate=a.malformed_rate,
                   retry_after=a.retry_after, grow_per_sec=a.grow_per_sec, ws_rate=a.ws_rate,
                   ws_drop_every=a.ws_drop_every, ws_malformed_rate=a.ws_malformed_rate,
                   ws_ignore_close=a.ws_ignore_close, seed=a.seed)

    async def run() -> None:
        async with serve(a.host, a.port, **options) as (url, _):
            print(f"mock server listening on {url}  (HTTP {url}/items, WS {url.replace('http', 'ws', 1)}/ws)",
                  flush=True)
            await asyncio.Event().wait()

    with contextlib.suppress(KeyboardInterrupt):
        asyncio.run(run())


if __name__ == "__main__":
    main()
