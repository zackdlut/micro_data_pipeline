"""Tests for the ws-sub-source source. Run: python -m pytest <this directory>"""

import socket
import time
from pathlib import Path

from pipeline_engine.testing import arun_source, load_plugin
from tools.mock_server import serve

Plugin = load_plugin(Path(__file__).parent)

FAST = {"backoff_initial": 0.01, "backoff_max": 0.05, "jitter": 0}


def ws(url: str) -> str:
    return url.replace("http://", "ws://") + "/ws"


def test_plugin_id():
    assert Plugin.plugin_id == "ws-sub-source"


async def test_subscribes_and_streams_messages():
    async with serve(ws_rate=2000) as (url, state):
        result = await arun_source(Plugin, {"url": ws(url), "topic": "prices", "max_messages": 50})
    assert result.exit_code == 0
    assert len(result.outputs) == 50
    assert {r["topic"] for r in result.outputs} == {"prices"}
    seqs = [r["seq"] for r in result.outputs]
    assert seqs == sorted(seqs) and len(set(seqs)) == 50


async def test_reconnects_after_flash_disconnects():
    async with serve(ws_rate=2000, ws_drop_every=20) as (url, state):
        result = await arun_source(Plugin, {"url": ws(url), "topic": "t", "max_messages": 75, **FAST})
    assert len(result.outputs) == 75
    assert state.ws_connections >= 4 and result.plugin.connections >= 4
    seqs = [r["seq"] for r in result.outputs]
    assert seqs == sorted(set(seqs))


async def test_malformed_frames_are_dead_lettered():
    async with serve(ws_rate=2000, ws_malformed_rate=0.2, seed=4) as (url, state):
        result = await arun_source(Plugin, {"url": ws(url), "max_messages": 100})
    assert len(result.outputs) == 100
    assert result.dead_letters, "expected malformed frames in the dead-letter output"
    assert all("not valid JSON" in d["error"]["message"] for d in result.dead_letters)


async def test_unbounded_stream_stops_on_shutdown_request():
    async with serve(ws_rate=500) as (url, _):
        result = await arun_source(Plugin, {"url": ws(url)}, timeout=0.5)
    assert result.exit_code == 0
    assert len(result.outputs) > 10
    assert result.plugin._session.closed


async def test_unreachable_server_gives_up_gracefully():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    result = await arun_source(Plugin, {"url": f"ws://127.0.0.1:{port}/ws", "max_reconnects": 2, **FAST})
    assert result.exit_code == 0 and result.outputs == []


async def test_peer_ignoring_close_handshake_does_not_block_shutdown():
    async with serve(ws_rate=2000, ws_ignore_close=True) as (url, _):
        started = time.monotonic()
        result = await arun_source(Plugin, {"url": ws(url), "max_messages": 20, "close_timeout": 0.3})
        elapsed = time.monotonic() - started
    assert len(result.outputs) == 20
    assert elapsed < 3, f"shutdown took {elapsed:.1f}s"
