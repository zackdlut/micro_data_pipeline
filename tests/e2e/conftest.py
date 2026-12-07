from __future__ import annotations

import json
import re
import subprocess
import sys
import urllib.request
from collections.abc import Callable, Iterator

import pytest

from tests.support import ROOT, cli_env


class MockServer:
    def __init__(self, proc: subprocess.Popen, url: str) -> None:
        self.proc = proc
        self.url = url
        self.ws_url = url.replace("http://", "ws://", 1) + "/ws"

    def stats(self) -> dict:
        with urllib.request.urlopen(f"{self.url}/stats", timeout=5) as resp:
            return json.loads(resp.read())


@pytest.fixture
def mock_server() -> Iterator[Callable[..., MockServer]]:
    """Factory: ``mock_server(fail_rate=0.3, ws_drop_every=40)`` -> running tools/mock_server.py."""
    procs: list[subprocess.Popen] = []

    def start(**options: object) -> MockServer:
        args = [sys.executable, str(ROOT / "tools" / "mock_server.py"), "--port", "0"]
        for key, value in options.items():
            flag = "--" + key.replace("_", "-")
            if value is True:
                args.append(flag)
            else:
                args += [flag, str(value)]
        proc = subprocess.Popen(args, cwd=ROOT, env=cli_env(), stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                                text=True)
        procs.append(proc)
        assert proc.stdout is not None
        line = proc.stdout.readline()
        match = re.search(r"listening on (http://[\d.]+:\d+)", line)
        assert match, f"mock server did not start: {line!r}"
        return MockServer(proc, match.group(1))

    yield start
    for proc in procs:
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
