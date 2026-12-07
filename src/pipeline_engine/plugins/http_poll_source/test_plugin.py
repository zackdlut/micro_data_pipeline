"""Tests for the http-poll-source source. Run: python -m pytest <this directory>"""

import asyncio
from pathlib import Path

from aiohttp import web

from pipeline_engine.testing import arun_source, load_plugin
from tools.mock_server import serve

Plugin = load_plugin(Path(__file__).parent)

FAST_RETRY = {"backoff_initial": 0.005, "backoff_max": 0.02, "jitter": 0}


def test_plugin_id():
    assert Plugin.plugin_id == "http-poll-source"


async def test_unpacks_pages_and_follows_cursor():
    async with serve(items=95, page_size=10) as (url, state):
        result = await arun_source(Plugin, {"url": f"{url}/items", "max_polls": 1, "interval_seconds": 0})
    assert result.exit_code == 0
    assert [r["id"] for r in result.outputs] == list(range(1, 96))
    assert result.plugin.cursor == "95"


async def test_retries_429_and_503_without_losing_or_duplicating_items():
    async with serve(items=95, page_size=10, fail_rate=0.4, seed=11) as (url, state):
        result = await arun_source(Plugin, {"url": f"{url}/items", "max_polls": 1, "max_retries": 20, **FAST_RETRY})
    assert [r["id"] for r in result.outputs] == list(range(1, 96))
    assert state.failures > 0 and result.plugin.retries == state.failures


async def test_cursor_state_survives_poll_cycles():
    async with serve(items=10, page_size=4) as (url, state):
        async def grow():
            await asyncio.sleep(0.15)
            state.items = 17

        grower = asyncio.create_task(grow())
        result = await arun_source(Plugin, {"url": f"{url}/items", "max_polls": 3, "interval_seconds": 0.2,
                                            "has_more_path": "has_more"})
        await grower
    assert [r["id"] for r in result.outputs] == list(range(1, 18))


async def test_malformed_body_is_dead_lettered_and_polling_continues():
    async with serve(items=30, page_size=10, malformed_rate=0.4, seed=3) as (url, state):
        result = await arun_source(Plugin, {"url": f"{url}/items", "max_polls": 25, "interval_seconds": 0})
    assert [r["id"] for r in result.outputs] == list(range(1, 31))
    assert state.malformed > 0 and len(result.dead_letters) == state.malformed
    assert all("not valid JSON" in d["error"]["message"] for d in result.dead_letters)


async def test_exhausted_retries_skip_cycle_without_crashing():
    async with serve(items=5, fail_rate=1.0) as (url, state):
        result = await arun_source(Plugin, {"url": f"{url}/items", "max_polls": 2, "max_retries": 2,
                                            "interval_seconds": 0, **FAST_RETRY})
    assert result.exit_code == 0 and result.outputs == []
    assert state.requests == 6


async def test_non_object_items_are_dead_lettered():
    async def handler(request):
        return web.json_response([{"id": 1}, 42, "x", {"id": 2}])

    app = web.Application()
    app.router.add_get("/", handler)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    try:
        result = await arun_source(Plugin, {"url": f"http://127.0.0.1:{port}/", "items_path": None,
                                            "cursor_path": None, "max_polls": 1})
    finally:
        await runner.cleanup()
    assert result.outputs == [{"id": 1}, {"id": 2}]
    assert [d["record"]["item"] for d in result.dead_letters] == [42, "x"]


async def test_stop_request_interrupts_polling_promptly():
    async with serve(items=3) as (url, _):
        result = await arun_source(Plugin, {"url": f"{url}/items", "interval_seconds": 60}, timeout=0.3)
    assert result.exit_code == 0 and len(result.outputs) == 3
    assert result.result.duration_s < 5
