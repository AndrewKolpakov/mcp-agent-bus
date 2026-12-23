from __future__ import annotations

import logging
import subprocess
import sys
from pathlib import Path

import httpx
import pytest

from agent_bus.logfile import DropSuccessfulRequests, SharedLogHandler


def _record(text: str) -> logging.LogRecord:
    return logging.LogRecord("t", logging.INFO, "", 0, text, None, None)


def test_a_full_log_is_moved_aside_and_only_one_old_file_is_kept(tmp_path: Path) -> None:
    path = tmp_path / "server.log"
    handler = SharedLogHandler(path, max_bytes=100)
    for n in range(50):
        handler.emit(_record(f"line {n:04}"))
    handler.close()
    assert sorted(p.name for p in tmp_path.iterdir()) == ["server.log", "server.log.1"]
    lines = (tmp_path / "server.log.1").read_text() + path.read_text()
    assert lines.splitlines()[-1] == "line 0049"
    assert all(p.stat().st_size <= 110 for p in tmp_path.iterdir())
    assert all(p.stat().st_mode & 0o777 == 0o600 for p in tmp_path.iterdir())


def test_a_process_follows_a_log_that_another_one_moved(tmp_path: Path) -> None:
    path = tmp_path / "server.log"
    one, two = (SharedLogHandler(path, max_bytes=30) for _ in range(2))
    two.emit(_record("two: before"))
    one.emit(_record("one: this fills the log up"))
    one.emit(_record("one: after"))
    two.emit(_record("two: after"))
    one.close()
    two.close()
    assert path.read_text() == "one: after\ntwo: after\n"


def test_many_processes_lose_nothing_at_a_rotation(tmp_path: Path) -> None:
    code = """
import logging, sys
from pathlib import Path
from agent_bus.logfile import SharedLogHandler
h = SharedLogHandler(Path(sys.argv[1]), max_bytes=20_000)
for n in range(1000):
    h.emit(logging.LogRecord("t", 20, "", 0, f"{sys.argv[2]} {n:04}", None, None))
"""
    path = tmp_path / "server.log"
    # 4 x 1000 lines of 7 bytes: exactly one rotation, so every line must still be there.
    running = [subprocess.Popen([sys.executable, "-c", code, str(path), str(i)]) for i in range(4)]
    assert [p.wait(30) for p in running] == [0] * 4
    assert (tmp_path / "server.log.1").exists()
    text = "".join(p.read_text() for p in tmp_path.iterdir())
    assert sorted(text.splitlines()) == [f"{i} {n:04}" for i in range(4) for n in range(1000)]


def test_a_log_that_cannot_be_written_does_not_raise(tmp_path: Path) -> None:
    folder = tmp_path / "bus"
    folder.mkdir()
    handler = SharedLogHandler(folder / "server.log")
    (folder / "server.log").unlink()
    folder.rmdir()
    handler.emit(_record("lost"))
    folder.mkdir()
    handler.emit(_record("back"))
    handler.close()
    assert (folder / "server.log").read_text() == "back\n"


@pytest.mark.parametrize(("status", "kept"), [(200, 0), (304, 0), (404, 1), (503, 1)])
def test_only_refused_requests_are_logged(
    status: int, kept: int, caplog: pytest.LogCaptureFixture
) -> None:
    transport = httpx.MockTransport(lambda _: httpx.Response(status))
    with caplog.at_level(logging.INFO, "httpx"), httpx.Client(transport=transport) as client:
        client.get("http://hub/session")
    assert len(caplog.records) == 1
    assert sum(map(DropSuccessfulRequests().filter, caplog.records)) == kept


def test_other_lines_are_never_dropped() -> None:
    assert DropSuccessfulRequests().filter(_record("HTTP Request: 200"))
