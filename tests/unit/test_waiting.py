"""A long-lived server reads the log's new lines, not the whole log, while it waits.

The log only grows, and parsing 50 MB takes over half a second, so a poll
that replays it every POLL_SECONDS keeps a CPU core busy for as long as the
wait lasts.
"""

from __future__ import annotations

import gc
import time
from collections.abc import Callable
from pathlib import Path

import anyio
import pytest

from agent_bus import server as server_module
from agent_bus.bus import Bus
from agent_bus.config import load
from agent_bus.models import MessageEvent
from agent_bus.server import BusServer
from agent_bus.state import BusState
from agent_bus.store import ReadResult, Store
from agent_bus.transcript import Transcript


class CountingStore(Store):
    """Counts the reads that start at the beginning of the log."""

    def __init__(self, bus_dir: Path) -> None:
        super().__init__(bus_dir)
        self.replays = 0

    def read_from(self, offset: int = 0) -> ReadResult:
        if offset == 0:
            self.replays += 1
        return super().read_from(offset)


@pytest.fixture
def bus_dir(tmp_path: Path) -> Path:
    return tmp_path / "bus"


@pytest.fixture
def counted(bus_dir: Path, monkeypatch: pytest.MonkeyPatch) -> tuple[BusServer, CountingStore]:
    monkeypatch.setattr(server_module, "POLL_SECONDS", 0.01)
    Bus(Store(bus_dir), "alice").send("carol", "the log is not empty")
    app = BusServer(load({"AGENT_BUS_SESSION": "1", "AGENT_BUS_NAME": "bob"}, bus_dir=str(bus_dir)))
    store = CountingStore(bus_dir)
    assert app.bus is not None
    app.store = app.bus.store = store
    return app, store


def _wait(app: BusServer, seconds: float, meanwhile: Callable[[], object]) -> float:
    """Run one wait of up to `seconds`, call `meanwhile` during it, return how long it took."""

    async def later() -> None:
        await anyio.sleep(0.1)
        meanwhile()

    async def main() -> float:
        started = time.monotonic()
        async with anyio.create_task_group() as tg:
            tg.start_soon(later)
            await app.wait_for_unread(started + seconds)
            took = time.monotonic() - started
        return took

    return anyio.run(main)


def test_a_wait_replays_the_log_once_whatever_others_write(
    counted: tuple[BusServer, CountingStore], bus_dir: Path
) -> None:
    app, store = counted
    took = _wait(app, 0.5, lambda: _send(bus_dir, "carol", "not for bob"))
    assert took >= 0.5
    assert store.replays == 1


def test_a_wait_ends_at_the_message_and_not_at_the_deadline(
    counted: tuple[BusServer, CountingStore], bus_dir: Path
) -> None:
    app, store = counted
    assert _wait(app, 10, lambda: _send(bus_dir, "bob", "for bob")) < 5
    # One replay at the start, one to see that the new message is unread.
    assert store.replays == 2


def test_a_wait_does_not_begin_when_a_message_is_unread(
    counted: tuple[BusServer, CountingStore], bus_dir: Path
) -> None:
    app, store = counted
    _send(bus_dir, "bob", "already here")
    assert _wait(app, 10, lambda: None) < 5
    assert store.replays == 1


def test_a_message_acked_elsewhere_before_the_poll_does_not_end_the_wait(
    counted: tuple[BusServer, CountingStore], bus_dir: Path
) -> None:
    app, _ = counted

    def sent_and_acked() -> None:
        message = _send(bus_dir, "bob", "handled by bob's other session")
        Bus(Store(bus_dir), "bob").ack(message.id)

    assert _wait(app, 0.5, sent_and_acked) >= 0.5


def test_confirming_pushes_replays_the_log_once(
    counted: tuple[BusServer, CountingStore], bus_dir: Path, tmp_path: Path
) -> None:
    app, store = counted
    app.transcript = Transcript(tmp_path / "claude-config", "session-1")
    message = _send(bus_dir, "bob", "pushed, not in the transcript yet")
    app.pending[message.id] = time.monotonic() + 60
    for _ in range(20):
        app.confirm()
    assert message.id in app.pending
    assert store.replays == 1

    Bus(Store(bus_dir), "bob").ack(message.id)
    app.confirm()
    assert app.pending == {}
    assert message.id in app.received
    assert store.replays == 1


def test_a_replay_keeps_only_the_messages_it_was_asked_for(
    counted: tuple[BusServer, CountingStore], bus_dir: Path
) -> None:
    """The delivery loop runs for the whole session, so what it keeps, the session keeps."""
    app, store = counted
    body = "a body that only the log should hold"
    _send(bus_dir, "carol", body)
    mine = _send(bus_dir, "bob", "for bob")
    missed, offset = app.replay(BusState.undelivered)
    gc.collect()
    assert [m.id for m in missed] == [mine.id]
    assert offset == store.size()
    assert not [o for o in gc.get_objects() if isinstance(o, MessageEvent) and o.body == body]


def _send(bus_dir: Path, to: str, body: str) -> MessageEvent:
    return Bus(Store(bus_dir), "alice").send(to, body)
