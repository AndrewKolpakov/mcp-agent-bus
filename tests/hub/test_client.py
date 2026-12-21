"""The hub client against the real `Hub` on moto, joined by an in-process HTTP transport."""

from __future__ import annotations

import dataclasses
import json
import threading
import time
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import anyio
import httpx
import pytest
from hubfakes import BLOB_HOST, FakeBlobs, blobs, clock, hub, pusher, table, tokens
from websockets.exceptions import ConnectionClosedError

from agent_bus import remote
from agent_bus.bus import Bus, BusError, HubUnavailableError, RateLimitError
from agent_bus.hub import app
from agent_bus.hub.app import Hub
from agent_bus.hub.table import Claim, Table
from agent_bus.models import MessageEvent
from agent_bus.remote import HubApi, HubLink, HubRegistry, HubStore

__all__ = ["blobs", "clock", "hub", "pusher", "table", "tokens"]  # fixtures

URL = "https://hub.test"


def bridge(hub: Hub, *, delay: float = 0.0) -> httpx.MockTransport:
    """API Gateway in one function: the authorizer, then the Lambda's HTTP adapter."""

    def handle(request: httpx.Request) -> httpx.Response:
        if request.url.host == BLOB_HOST:
            # The bucket: it must never see the hub token.
            assert "authorization" not in request.headers
            assert isinstance(hub.blobs, FakeBlobs)
            status, body = hub.blobs.serve(
                request.method, request.url.path, request.url.params.get("sig", ""), request.content
            )
            return httpx.Response(status, content=body)
        token = request.headers.get("authorization", "").removeprefix("Bearer ").strip()
        if not token:
            return httpx.Response(401, json={"message": "Unauthorized"})
        agent = hub.table.agent_for_token(token)
        if agent is None:
            return httpx.Response(403, json={"message": "Forbidden"})
        event = {
            "requestContext": {
                "http": {"method": request.method, "path": request.url.path},
                "authorizer": {"lambda": {"agent": agent}},
            },
            "queryStringParameters": dict(request.url.params) or None,
            "body": request.content.decode() or None,
        }
        if delay:
            time.sleep(delay)
        out = app.http(event, hub)
        return httpx.Response(out["statusCode"], headers=out["headers"], content=out["body"])

    return httpx.MockTransport(handle)


Client = Callable[..., tuple[Bus, HubStore, HubRegistry]]


@pytest.fixture
def client(hub: Hub, tokens: dict[str, str], tmp_path: Path) -> Client:
    hub.rate_limit = 1000

    def make(agent: str, *, delay: float = 0.0) -> tuple[Bus, HubStore, HubRegistry]:
        api = HubApi(URL, tokens[agent], transport=bridge(hub, delay=delay))
        store = HubStore(api, remote.hub_home(tmp_path, URL, agent))
        registry = HubRegistry(api)
        return Bus(store, agent, registry=registry), store, registry

    return make


def test_a_sent_message_reaches_the_mirror_only_through_sync(client: Client) -> None:
    alice, alice_store, _ = client("alice")
    _, bob_store, _ = client("bob")
    sent = alice.send("bob", "hello", kind="task")
    assert sent.seq == 1
    assert sent.sender == "alice"
    assert bob_store.read_all().events == []
    assert bob_store.sync() == 1
    assert bob_store.read_all().events == [sent]
    assert bob_store.sync() == 0
    assert alice_store.sync() == 1


def test_task_and_result_round_trip_through_the_hub(client: Client) -> None:
    alice, alice_store, _ = client("alice")
    bob, bob_store, _ = client("bob")
    task = alice.send("bob", "do it", kind="task")
    bob_store.sync()
    assert [m.id for m in bob.inbox()] == [task.id]
    result = bob.send("alice", "done", kind="result", reply_to=task.id)
    assert result.thread == task.thread
    bob_store.sync()
    assert bob.inbox() == []  # the reply acked the task
    alice_store.sync()
    assert [m.id for m in alice.inbox()] == [result.id]
    assert task.id in alice.state().acked


def test_a_thread_post_over_the_hub_keeps_the_thread_and_has_no_reply_to(client: Client) -> None:
    alice, alice_store, _ = client("alice")
    bob, bob_store, _ = client("bob")
    task = alice.send("bob", "do it", kind="task")
    bob_store.sync()
    result = bob.send("alice", "done", kind="result", reply_to=task.id)
    alice_store.sync()
    follow_up = alice.send("bob", "next", kind="task", thread=task.thread)
    assert follow_up.thread == task.thread
    assert follow_up.id != task.thread
    assert follow_up.reply_to is None
    bob_store.sync()
    assert [m.id for m in bob.history(thread=task.thread)] == [task.id, result.id, follow_up.id]
    assert [m.id for m in bob.inbox()] == [follow_up.id]
    # Nothing was acked by the thread post: the result is still unread by alice. Her mirror
    # is synced first, so an ack written on the hub side would be seen here.
    alice_store.sync()
    assert result.id not in alice.state().acked


def _old_hub(store: HubStore) -> list[dict[str, Any]]:
    """Make the store's hub answer hello without capabilities; return the records posted."""
    posted: list[dict[str, Any]] = []
    real_post = store.api.post_event

    def post(record: dict[str, Any]) -> dict[str, Any]:
        posted.append(record)
        return real_post(record)

    store.api.hello = lambda: {"agent": "alice", "ws": ""}  # type: ignore[method-assign]
    store.api.post_event = post  # type: ignore[method-assign]
    return posted


def test_a_thread_post_to_an_old_hub_fails_before_anything_is_posted(client: Client) -> None:
    alice, alice_store, _ = client("alice")
    task = alice.send("bob", "do it", kind="task")
    alice_store.sync()
    posted = _old_hub(alice_store)
    with pytest.raises(BusError) as err:
        alice.send("bob", "next", kind="task", thread=task.thread)
    assert str(err.value) == (
        "the hub does not support thread posts (hub too old); nothing was sent"
    )
    assert posted == []


def test_a_normal_send_to_an_old_hub_needs_no_capability(client: Client) -> None:
    alice, alice_store, _ = client("alice")
    task = alice.send("bob", "do it", kind="task")
    posted = _old_hub(alice_store)
    plain = alice.send("bob", "again", kind="task")
    assert plain.thread == plain.id
    assert [r["type"] for r in posted] == ["message"]
    assert task.id != plain.id


def test_a_thread_post_to_a_new_hub_is_accepted(client: Client) -> None:
    alice, alice_store, _ = client("alice")
    task = alice.send("bob", "do it", kind="task")
    alice_store.sync()
    assert "thread" in alice_store.api.hello()["capabilities"]
    follow_up = alice.send("bob", "next", kind="task", thread=task.thread)
    assert follow_up.thread == task.thread


def _count_hellos(store: HubStore) -> list[int]:
    """Count the hello calls the store's api makes (the list holds one running total)."""
    calls = [0]
    real_hello = store.api.hello

    def hello() -> dict[str, Any]:
        calls[0] += 1
        return real_hello()

    store.api.hello = hello  # type: ignore[method-assign]
    return calls


def test_a_positive_capability_is_asked_once_for_two_thread_posts(client: Client) -> None:
    alice, alice_store, _ = client("alice")
    task = alice.send("bob", "do it", kind="task")
    alice_store.sync()
    hellos = _count_hellos(alice_store)
    alice.send("bob", "one", kind="task", thread=task.thread)
    alice.send("bob", "two", kind="text", thread=task.thread)
    assert hellos == [1]


def test_a_negative_capability_is_not_cached_so_a_hub_upgrade_is_picked_up(
    client: Client,
) -> None:
    alice, alice_store, _ = client("alice")
    task = alice.send("bob", "do it", kind="task")
    alice_store.sync()
    real_hello = alice_store.api.hello
    alice_store.api.hello = lambda: {"agent": "alice", "ws": ""}  # type: ignore[method-assign]
    posted = alice_store.api.post_event
    sent: list[dict[str, Any]] = []

    def record(rec: dict[str, Any]) -> dict[str, Any]:
        sent.append(rec)
        return posted(rec)

    alice_store.api.post_event = record  # type: ignore[method-assign]
    with pytest.raises(BusError, match="hub too old"):
        alice.send("bob", "one", kind="task", thread=task.thread)
    assert sent == []
    # The hub is upgraded within the same session.
    alice_store.api.hello = real_hello  # type: ignore[method-assign]
    second = alice.send("bob", "two", kind="task", thread=task.thread)
    assert second.thread == task.thread
    assert len(sent) == 1


def test_a_failed_hello_is_not_cached(client: Client) -> None:
    alice, alice_store, _ = client("alice")
    task = alice.send("bob", "do it", kind="task")
    alice_store.sync()
    real_hello = alice_store.api.hello

    def down() -> dict[str, Any]:
        raise HubUnavailableError("hub down")

    alice_store.api.hello = down  # type: ignore[method-assign]
    with pytest.raises(HubUnavailableError):
        alice.send("bob", "one", kind="task", thread=task.thread)
    alice_store.api.hello = real_hello  # type: ignore[method-assign]
    assert alice.send("bob", "two", kind="task", thread=task.thread).thread == task.thread


def test_a_hub_that_drops_the_thread_after_a_positive_hello_is_reported_as_posted(
    client: Client,
) -> None:
    alice, alice_store, _ = client("alice")
    bob, bob_store, _ = client("bob")
    task = alice.send("bob", "do it", kind="task")
    alice_store.sync()
    hellos = _count_hellos(alice_store)
    alice.send("bob", "fine", kind="task", thread=task.thread)
    assert hellos == [1]
    real_post = alice_store.api.post_event

    def forgetful(rec: dict[str, Any]) -> dict[str, Any]:
        # A hub rolled back to a version that ignores the field.
        return real_post({k: v for k, v in rec.items() if k != "thread"})

    alice_store.api.post_event = forgetful  # type: ignore[method-assign]
    with pytest.raises(BusError) as err:
        alice.send("bob", "lost", kind="task", thread=task.thread)
    text = str(err.value)
    assert text.startswith("the hub put this message in a new thread ")
    assert f", not {task.thread}: it was posted, and the hub does not support thread posts" in text
    # It really was posted, in a thread of its own.
    bob_store.sync()
    lost = [m for m in bob.history(last=None) if m.body == "lost"]
    assert len(lost) == 1
    assert lost[0].thread == lost[0].id != task.thread
    assert f"new thread {lost[0].id}," in text
    # The capability is asked again after a mismatch.
    alice_store.api.post_event = real_post  # type: ignore[method-assign]
    alice.send("bob", "again", kind="task", thread=task.thread)
    assert hellos == [2]


def test_a_thread_post_of_a_result_or_a_handoff_is_refused_over_the_hub(client: Client) -> None:
    alice, _, _ = client("alice")
    bob, bob_store, _ = client("bob")
    task = alice.send("bob", "do it", kind="task")
    bob_store.sync()
    hellos = _count_hellos(bob_store)
    for kind in ("result", "await_human"):
        with pytest.raises(BusError, match="a thread post must be kind task or text"):
            bob.send("alice", "x", kind=kind, thread=task.thread)  # type: ignore[arg-type]
    assert hellos == [0]
    # The hub refuses it too, should a client send it anyway.
    with pytest.raises(BusError, match="a thread post must be kind task or text"):
        bob_store.api.post_event(
            {
                "id": "01HZZZZZZZZZZZZZZZZZZZZZZZ",
                "type": "message",
                "sender": "bob",
                "to": "alice",
                "kind": "result",
                "body": "x",
                "thread": task.thread,
            }
        )


def test_the_hub_client_applies_the_same_thread_rules_as_the_local_bus(client: Client) -> None:
    alice, alice_store, _ = client("alice")
    bob, bob_store, _ = client("bob")
    dave, dave_store, _ = client("dave")
    task = alice.send("bob", "do it", kind="task")
    alice_store.sync()
    with pytest.raises(BusError, match="pass reply_to or thread, not both"):
        alice.send("bob", "x", reply_to=task.id, thread=task.thread)
    with pytest.raises(BusError, match="unknown thread: NOPE"):
        alice.send("bob", "x", thread="NOPE")
    with pytest.raises(BusError, match="must be the thread's other participant"):
        alice.send("dave", "x", thread=task.thread)
    # dave is on alice's team but not a party of the thread.
    dave_store.sync()
    with pytest.raises(BusError, match="unknown thread"):
        dave.send("bob", "x", thread=task.thread)
    # replying to a result is still refused through the hub.
    bob_store.sync()
    result = bob.send("alice", "done", kind="result", reply_to=task.id)
    alice_store.sync()
    with pytest.raises(BusError, match="ends its chain"):
        alice.send("bob", "thanks", reply_to=result.id)


def test_peers_are_teammates_and_count_only_my_unacked(client: Client) -> None:
    alice, alice_store, _ = client("alice")
    dave, _, _ = client("dave")
    alice.send("bob", "one")
    dave.send("bob", "from dave")
    alice_store.sync()
    peers = {p.name: p for p in alice.peers()}
    assert set(peers) == {"bob", "dave"}
    assert peers["bob"].unread_by_them == 1


def test_hub_refusals_reach_the_model_as_bus_errors(client: Client, hub: Hub) -> None:
    alice, _, _ = client("alice")
    with pytest.raises(BusError, match="carol is not on any of your teams"):
        alice.send("carol", "x")
    hub.rate_limit = 1
    alice.send("bob", "one")
    with pytest.raises(RateLimitError, match="await_human"):
        alice.send("bob", "two")


def test_a_revoked_token_is_named_as_such(
    client: Client, table: Table, tokens: dict[str, str]
) -> None:
    alice, _, _ = client("alice")
    table.client.delete_item(
        TableName=table.name,
        Key={"pk": {"S": f"TOKEN#{remote_hash(tokens['alice'])}"}, "sk": {"S": "AGENT"}},
    )
    with pytest.raises(BusError, match="refused this agent's token"):
        alice.send("bob", "x")


def remote_hash(token: str) -> str:
    from agent_bus.hub.table import token_hash

    return token_hash(token)


@pytest.mark.parametrize(
    "respond",
    [
        lambda r: httpx.Response(502, json={"message": "Internal Server Error"}),
        lambda r: httpx.Response(429, json={"message": "Too Many Requests"}),
    ],
)
def test_gateway_failures_are_unavailability(
    respond: Callable[[httpx.Request], httpx.Response], tmp_path: Path
) -> None:
    api = HubApi(URL, "ab_x", transport=httpx.MockTransport(respond))
    with pytest.raises(HubUnavailableError):
        api.peers()


def test_network_errors_are_unavailability() -> None:
    def fail(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("no route", request=request)

    with pytest.raises(HubUnavailableError, match="unreachable"):
        HubApi(URL, "ab_x", transport=httpx.MockTransport(fail)).peers()


# --- the mirror -----------------------------------------------------------------


def test_a_torn_last_line_is_ended_before_new_lines(client: Client) -> None:
    alice, _, _ = client("alice")
    _, bob_store, _ = client("bob")
    first = alice.send("bob", "one")
    bob_store.sync()
    with (bob_store.home / "log.jsonl").open("ab") as fh:
        fh.write(b'{"type": "message", "seq": 9')
    second = alice.send("bob", "two")
    assert bob_store.sync() == 1
    result = bob_store.read_all()
    assert result.events == [first, second]
    assert result.skipped == 1


def test_concurrent_syncs_write_each_event_once(client: Client) -> None:
    alice, _, _ = client("alice")
    sent = [alice.send("bob", f"m{i}").seq for i in range(5)]
    _, bob_store, _ = client("bob", delay=0.05)
    threads = [threading.Thread(target=bob_store.sync) for _ in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert [e.seq for e in bob_store.read_all().events] == sent


def test_sync_pages_and_skips_what_it_already_has(
    client: Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(remote, "PAGE", 2)
    alice, _, _ = client("alice")
    sent = [alice.send("bob", f"m{i}").seq for i in range(5)]
    _, bob_store, _ = client("bob")
    real = bob_store.api.events
    # A hub that repeats the page boundary must not duplicate lines.
    monkeypatch.setattr(bob_store.api, "events", lambda after: real(max(0, after - 1), 2))
    assert bob_store.sync() == 5
    assert [e.seq for e in bob_store.read_all().events] == sent


def test_last_seq_reaches_past_a_long_tail(client: Client, monkeypatch: pytest.MonkeyPatch) -> None:
    alice, _, _ = client("alice")
    _, bob_store, _ = client("bob")
    alice.send("bob", "short")
    alice.send("bob", "x" * 5000)
    bob_store.sync()
    monkeypatch.setattr(remote, "TAIL_BYTES", 1000)
    alice.send("bob", "next")
    assert bob_store.sync() == 1
    assert [e.seq for e in bob_store.read_all().events] == [1, 2, 3]


# --- the registry -------------------------------------------------------------


def test_claims_need_a_connection_and_one_live_session_wins(client: Client, hub: Hub) -> None:
    _, _, first = client("bob")
    _, _, second = client("bob")
    assert not first.claim("bob", "s1", 0)
    hub.connect("bob", "c1", "https://ws")
    hub.connect("bob", "c2", "https://ws")
    first.connection, second.connection = "c1", "c2"
    assert first.claim("bob", "s1", 0)
    assert not second.claim("bob", "s2", 0)
    assert first.heartbeat("bob", "s1")
    first.connection = "c3"  # reconnected; the heartbeat moves the claim to it
    hub.connect("bob", "c3", "https://ws")
    assert first.heartbeat("bob", "s1")
    assert hub.table.claim_of("bob") == Claim("s1", "c3")
    first.release("bob", "s1")
    assert second.claim("bob", "s2", 0)


def test_heartbeat_keeps_the_channel_while_the_hub_is_unreachable() -> None:
    def fail(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("down", request=request)

    registry = HubRegistry(HubApi(URL, "ab_x", transport=httpx.MockTransport(fail)))
    registry.connection = "c1"
    assert registry.heartbeat("bob", "s1")
    assert not registry.claim("bob", "s1", 0)


def test_peers_are_fetched_once_per_ttl(client: Client) -> None:
    _, _, registry = client("alice")
    calls: list[int] = []
    real = registry.api.peers

    def counted() -> list[dict[str, Any]]:
        calls.append(1)
        return real()

    registry.api.peers = counted  # type: ignore[method-assign]
    clock = [0.0]
    registry.clock = lambda: clock[0]
    assert registry.teammates("alice") == {"bob", "dave"}
    assert registry.live_agents() == set()
    clock[0] += remote.PEERS_TTL_SECONDS + 1
    registry.live_agents()
    assert len(calls) == 2


# --- the socket ---------------------------------------------------------------


class FakeSocket:
    def __init__(self, frames: list[dict[str, Any]]) -> None:
        self.frames = frames
        self.sent: list[str] = []
        self.close_code = 1001

    async def send(self, data: str) -> None:
        self.sent.append(data)

    def __aiter__(self) -> FakeSocket:
        return self

    async def __anext__(self) -> str:
        if not self.frames:
            await anyio.sleep(0.05)
            raise StopAsyncIteration
        await anyio.sleep(0.01)
        return json.dumps(self.frames.pop(0))


def test_link_learns_its_connection_syncs_on_push_and_reconnects(
    client: Client, hub: Hub, monkeypatch: pytest.MonkeyPatch
) -> None:
    alice, _, _ = client("alice")
    _, bob_store, bob_registry = client("bob")
    alice.send("bob", "waiting since before the socket")
    sockets: list[FakeSocket] = []
    seen: list[str | None] = []
    at_open: list[str | None] = []

    @asynccontextmanager
    async def opener(url: str, **kwargs: Any) -> AsyncIterator[FakeSocket]:
        assert kwargs["subprotocols"] == ["agent-bus", "ab_token"]
        at_open.append(bob_registry.connection)
        frames: list[dict[str, Any]] = [{"type": "pong", "connection": f"c{len(sockets)}"}]
        if not sockets:
            frames.append({"seq": 2})
        ws = FakeSocket(frames)
        sockets.append(ws)
        yield ws
        seen.append(bob_registry.connection)

    monkeypatch.setattr(remote, "MAX_BACKOFF_SECONDS", 0.01)
    link = HubLink("wss://ws", "ab_token", bob_store, bob_registry, opener=opener)

    async def main() -> None:
        with anyio.move_on_after(3):
            async with anyio.create_task_group() as tg:
                tg.start_soon(link.run)
                await link.connected.wait()
                alice.send("bob", "pushed")
                while len(sockets) < 2 or len(bob_store.read_all().events) < 2:
                    await anyio.sleep(0.02)
                tg.cancel_scope.cancel()

    monkeypatch.setattr(anyio, "sleep", _fast_sleep(anyio.sleep))
    anyio.run(main)
    assert seen[0] == "c0"
    # A closed socket's id is never offered in a claim after it closes.
    assert set(at_open) == {None}
    assert json.loads(sockets[0].sent[0]) == {"action": "ping"}
    assert [m.body for m in bob_store.read_all().events if isinstance(m, MessageEvent)] == [
        "waiting since before the socket",
        "pushed",
    ]


class DroppedSocket(FakeSocket):
    """A socket that dies without a close frame (code 1006), on receive or on send."""

    def __init__(self, frames: list[dict[str, Any]], *, on_send: bool) -> None:
        super().__init__(frames)
        self.on_send = on_send

    async def send(self, data: str) -> None:
        if self.on_send:
            raise ConnectionClosedError(None, None)
        await super().send(data)

    async def __anext__(self) -> str:
        if not self.frames:
            await anyio.sleep(0.05)
            raise ConnectionClosedError(None, None)
        return await super().__anext__()


@pytest.mark.parametrize("on_send", [False, True], ids=["on-receive", "on-ping"])
def test_link_reconnects_after_a_socket_drops_without_a_close_frame(
    client: Client, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture, on_send: bool
) -> None:
    _, bob_store, bob_registry = client("bob")
    sockets: list[DroppedSocket] = []

    @asynccontextmanager
    async def opener(url: str, **kwargs: Any) -> AsyncIterator[DroppedSocket]:
        ws = DroppedSocket([{"type": "pong", "connection": f"c{len(sockets)}"}], on_send=on_send)
        sockets.append(ws)
        yield ws

    monkeypatch.setattr(remote, "MAX_BACKOFF_SECONDS", 0.01)
    link = HubLink("wss://ws", "ab_token", bob_store, bob_registry, opener=opener)

    async def main() -> None:
        with anyio.move_on_after(3):
            async with anyio.create_task_group() as tg:
                tg.start_soon(link.run)
                while len(sockets) < 3:
                    await anyio.sleep(0.02)
                tg.cancel_scope.cancel()

    monkeypatch.setattr(anyio, "sleep", _fast_sleep(anyio.sleep))
    anyio.run(main)
    assert len(sockets) >= 3
    assert "hub socket: ConnectionClosedError" in caplog.text


def test_the_server_starts_a_failed_link_again(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    from agent_bus import server as server_module

    remote.write_token(remote.hub_home(tmp_path / "bus", URL, "bob") / remote.TOKEN_NAME, "ab_x")
    server = _hub_server(tmp_path)
    server.link.ws_url = "wss://ws"
    runs: list[int] = []

    async def run() -> None:
        runs.append(1)
        if len(runs) == 1:
            raise ValueError("not a link error")
        await anyio.sleep_forever()

    monkeypatch.setattr(server.link, "run", run)
    monkeypatch.setattr(server_module, "HELLO_RETRY_SECONDS", 0.01)

    async def main() -> None:
        with anyio.move_on_after(1):
            async with anyio.create_task_group() as tg:
                tg.start_soon(server.keep_link)
                while len(runs) < 2:
                    await anyio.sleep(0.01)
                tg.cancel_scope.cancel()

    anyio.run(main)
    assert len(runs) == 2
    assert "hub link failed" in caplog.text
    assert "ValueError: not a link error" in caplog.text


def test_a_failed_background_task_stops_the_server_at_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    from agent_bus import server as server_module

    server = _hub_server(tmp_path)
    released: list[bool] = []
    monkeypatch.setattr(server, "release", lambda: released.append(True))

    def exit_now(code: int) -> None:
        raise SystemExit(code)

    monkeypatch.setattr("agent_bus.server.os._exit", exit_now)

    async def broken(arg: str) -> None:
        raise RuntimeError(f"broken {arg}")

    with pytest.raises(SystemExit) as stopped:
        anyio.run(server_module.exit_on_error, server, broken, "loop")
    assert stopped.value.code == 1
    assert released == [True]
    assert "broken failed; stopping the server" in caplog.text
    assert "RuntimeError: broken loop" in caplog.text


# --- a hub out of reach under the server's own loops ---------------------------


class _Heard:
    """A transcript that shows each msg_id once, as the real one does."""

    def __init__(self, *msg_ids: str) -> None:
        self.fresh = set(msg_ids)

    def new_channel_ids(self) -> set[str]:
        fresh, self.fresh = self.fresh, set()
        return fresh


class _Silent(_Heard):
    """No transcript where one is looked for: the layout is not a known one."""

    config_dir = Path("/nowhere")

    def path(self) -> None:
        return None

    def layout_known(self) -> bool:
        return False


class _Unstable:
    """The hub's `POST /events` for the server under test: up, down, slow or losing its answer."""

    def __init__(self, store: HubStore, monkeypatch: pytest.MonkeyPatch) -> None:
        self.real = store.api.post_event
        self.mode = "up"
        self.tries: list[str] = []
        monkeypatch.setattr(store.api, "post_event", self)

    def __call__(self, record: dict[str, Any]) -> dict[str, Any]:
        self.tries.append(record["id"])
        if self.mode == "up":
            return self.real(record)
        if self.mode == "answer lost":
            self.real(record)
        if self.mode == "slow":
            time.sleep(0.5)
        if self.mode == "not the hub":
            raise json.JSONDecodeError("Expecting value", "<html>", 0)
        raise HubUnavailableError("hub unreachable: timed out")


def _receiver(
    client: Client, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, *bodies: str
) -> tuple[Any, _Unstable, list[str]]:
    """Bob's server, holding the channel, and the messages that wait for him."""
    from agent_bus import server as server_module

    alice, _, _ = client("alice")
    bob, store, _ = client("bob")
    sent = [alice.send("bob", body).id for body in bodies]
    store.sync()
    remote.write_token(remote.hub_home(tmp_path / "bus", URL, "bob") / remote.TOKEN_NAME, "ab_x")
    server = _hub_server(tmp_path)
    server.bus, server.store, server.link.store = bob, store, store
    server.owns_channel = True
    server.settle_seconds = 0.0
    server.tools_listed.set()
    monkeypatch.setattr(server_module, "POLL_SECONDS", 0.01)
    monkeypatch.setattr(server_module, "MARK_RETRY_SECONDS", 0.05, raising=False)
    return server, _Unstable(store, monkeypatch), sent


def _run_for(seconds: float, *loops: Callable[[], Any]) -> None:
    async def main() -> None:
        with anyio.move_on_after(seconds):
            async with anyio.create_task_group() as tg:
                for loop in loops:
                    tg.start_soon(loop)

    anyio.run(main)


def _until(done: Callable[[], bool], *loops: Callable[[], Any]) -> None:
    async def main() -> None:
        with anyio.fail_after(5):
            async with anyio.create_task_group() as tg:
                for loop in loops:
                    tg.start_soon(loop)
                while not done():
                    await anyio.sleep(0.01)
                tg.cancel_scope.cancel()

    anyio.run(main)


def _marks(client: Client) -> list[str]:
    """Every delivery mark the hub holds, a double one twice."""
    _, store, _ = client("alice")
    store.sync()
    return [e.id for e in store.read_all().events if e.type == "delivered"]


def test_a_confirmed_message_is_marked_once_the_hub_is_back(
    client: Client,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    # 2026-12-18: the first failed mark ended the server.
    server, hub_post, sent = _receiver(client, tmp_path, monkeypatch, "one", "two")
    server.transcript = _Heard(*sent)
    server.pending.update({msg_id: time.monotonic() + 60 for msg_id in sent})
    hub_post.mode = "down"
    _run_for(0.3, server.confirm_loop)
    assert _marks(client) == []
    assert f"cannot record {sent[0]} as delivered: hub unreachable: timed out" in caplog.text

    hub_post.mode = "up"
    _until(lambda: len(_marks(client)) == 2, server.confirm_loop)
    _run_for(0.2, server.confirm_loop)
    assert _marks(client) == sorted(sent)


def test_a_mark_whose_answer_was_lost_is_not_made_twice(
    client: Client, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    server, hub_post, sent = _receiver(client, tmp_path, monkeypatch, "hello")
    server.transcript = _Heard(*sent)
    server.pending[sent[0]] = time.monotonic() + 60
    hub_post.mode = "answer lost"
    _until(lambda: bool(hub_post.tries), server.confirm_loop)
    hub_post.mode = "up"
    _run_for(0.3, server.confirm_loop)
    assert _marks(client) == sent


def test_a_failed_mark_waits_before_the_next_try_and_leaves_the_tools_free(
    client: Client, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from agent_bus import server as server_module

    server, hub_post, sent = _receiver(client, tmp_path, monkeypatch, "one", "two")
    monkeypatch.setattr(server_module, "MARK_RETRY_SECONDS", 60.0, raising=False)
    server.transcript = _Heard(*sent)
    server.pending.update({msg_id: time.monotonic() + 60 for msg_id in sent})
    hub_post.mode = "slow"
    gaps: list[float] = []

    async def tools() -> None:
        while True:
            before = time.monotonic()
            await anyio.sleep(0.01)
            gaps.append(time.monotonic() - before)

    _run_for(1.0, server.confirm_loop, tools)
    assert hub_post.tries == [min(sent)]
    assert max(gaps) < 0.4


def test_one_refused_mark_does_not_hold_back_the_others(
    client: Client,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    server, _, sent = _receiver(client, tmp_path, monkeypatch, "hello")
    unknown = "0" * 26  # sorts first, and the hub has no such message
    server.transcript = _Heard(unknown, *sent)
    server.pending.update({msg_id: time.monotonic() + 60 for msg_id in (unknown, *sent)})
    _until(lambda: _marks(client) == sent, server.confirm_loop)
    assert f"cannot record {unknown} as delivered: unknown message id" in caplog.text


def test_an_answer_that_is_not_the_hubs_does_not_end_the_loop(
    client: Client, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    server, hub_post, sent = _receiver(client, tmp_path, monkeypatch, "hello")
    server.transcript = _Heard(*sent)
    server.pending[sent[0]] = time.monotonic() + 60
    hub_post.mode = "not the hub"
    _run_for(0.2, server.confirm_loop)
    hub_post.mode = "up"
    _until(lambda: _marks(client) == sent, server.confirm_loop)


def test_an_unconfirmable_message_is_marked_once_the_hub_is_back(
    client: Client, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    server, hub_post, sent = _receiver(client, tmp_path, monkeypatch, "hello")
    server.transcript = _Silent()
    server.pending[sent[0]] = time.monotonic()
    hub_post.mode = "down"
    _run_for(0.2, server.confirm_loop)
    hub_post.mode = "up"
    _until(lambda: _marks(client) == sent, server.confirm_loop)


@pytest.mark.parametrize("channel", ["claude", "codex"])
def test_a_push_survives_a_hub_out_of_reach(
    client: Client, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, channel: str
) -> None:
    """A session with no transcript, and Codex: both mark right after the push."""
    server, hub_post, sent = _receiver(client, tmp_path, monkeypatch, "one", "two")
    pushed: list[str] = []
    if channel == "codex":
        server.cfg = dataclasses.replace(server.cfg, channel="codex")
        server.codex_thread = "thread-1"

        async def run_process(argv: list[str], *, check: bool) -> Any:
            pushed.append(argv[-1])
            return SimpleNamespace(returncode=0, stderr=b"")

        monkeypatch.setattr(anyio, "run_process", run_process)

    class Write:
        async def send(self, message: Any) -> None:
            pushed.append(message.message.root.params["meta"]["msg_id"])

    initialized = anyio.Event()
    initialized.set()

    async def watch() -> None:
        await server.watch(Write(), initialized)

    hub_post.mode = "down"
    _run_for(0.4, watch, server.confirm_loop)
    assert len(pushed) == 2
    hub_post.mode = "up"
    _until(lambda: len(_marks(client)) == 2, server.confirm_loop)
    assert _marks(client) == sorted(sent)


@pytest.mark.parametrize("mode", ["down", "up"])
def test_a_received_message_is_not_pushed_again_when_the_channel_comes_back(
    client: Client, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, mode: str
) -> None:
    """While its mark waits ("down"), and while the mirror has not seen the mark yet ("up")."""
    server, hub_post, sent = _receiver(client, tmp_path, monkeypatch, "hello")
    server.transcript = _Heard(*sent)
    server.pending[sent[0]] = time.monotonic() + 60
    hub_post.mode = mode
    _until(lambda: not server.pending and bool(hub_post.tries), server.confirm_loop)
    assert sent[0] not in server.bus.state().delivered
    pushed: list[Any] = []

    class Write:
        async def send(self, message: Any) -> None:
            pushed.append(message)

    initialized = anyio.Event()
    initialized.set()

    async def watch() -> None:
        await server.watch(Write(), initialized)

    _run_for(0.2, watch)
    assert pushed == []


def test_a_channel_lost_and_taken_within_one_poll_still_replays_what_was_lost(
    client: Client, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    server, _, sent = _receiver(client, tmp_path, monkeypatch, "hello")
    server.transcript = _Heard()
    monkeypatch.setattr(server.registry, "claim", lambda *_: True)
    pushed: list[str] = []

    class Write:
        async def send(self, message: Any) -> None:
            pushed.append(message.message.root.params["meta"]["msg_id"])

    initialized = anyio.Event()
    initialized.set()

    async def watch() -> None:
        await server.watch(Write(), initialized)

    async def lose_and_take() -> None:
        while not pushed:
            await anyio.sleep(0.01)
        await anyio.sleep(0.03)
        server.pending.clear()  # the push never reached the conversation
        server.owns_channel = False
        server.tend_channel()

    _until(lambda: len(pushed) == 2, watch, lose_and_take)
    assert pushed == [sent[0], sent[0]]


def test_the_channel_loop_survives_a_hub_out_of_reach(
    client: Client,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    server, _, _ = _receiver(client, tmp_path, monkeypatch)
    api = server.registry.api
    server.registry.connection = "c1"

    def down(*_: Any) -> Any:
        raise HubUnavailableError("hub unreachable: timed out")

    monkeypatch.setattr(api, "put_session", down)

    async def beat() -> None:
        await server.channel_loop(0.01)

    _run_for(0.1, beat)
    assert server.owns_channel is True
    server.owns_channel = False
    _run_for(0.1, beat)
    assert server.owns_channel is False
    assert "cannot refresh the channel claim" in caplog.text
    assert "cannot claim the channel" in caplog.text
    monkeypatch.setattr(api, "put_session", lambda *_: True)
    _until(lambda: bool(server.owns_channel), beat)


def _fast_sleep(real: Callable[[float], Any]) -> Callable[[float], Any]:
    """Backoff and ping intervals shrink so the test runs in well under a second."""

    async def sleep(delay: float) -> None:
        await real(min(delay, 0.05))

    return sleep


# --- the server in hub mode ---------------------------------------------------


def _hub_server(tmp_path: Path, agent: str = "bob") -> Any:
    from agent_bus.config import load
    from agent_bus.server import BusServer

    cfg = load(
        {"AGENT_BUS_SESSION": "1", "AGENT_BUS_NAME": agent, "AGENT_BUS_HUB": URL},
        bus_dir=str(tmp_path / "bus"),
    )
    return BusServer(cfg)


def test_a_server_without_a_token_stays_off_the_bus_and_says_why(tmp_path: Path) -> None:
    server = _hub_server(tmp_path)
    assert server.bus is None
    assert server.list_tools() == []
    assert "no hub token at" in server.instructions()


def test_a_server_whose_token_is_another_agents_stays_off_the_bus(tmp_path: Path) -> None:
    remote.write_token(remote.hub_home(tmp_path / "bus", URL, "bob") / remote.TOKEN_NAME, "ab_x")
    server = _hub_server(tmp_path)
    assert server.bus is not None
    server.backend.api.hello = lambda: {"agent": "mallory", "ws": "wss://ws"}
    anyio.run(server.check_hub)
    assert server.bus is None
    assert server.link is None
    assert "belongs to agent 'mallory', not 'bob'" in server.instructions()


def test_a_server_learns_the_socket_address_from_hello(tmp_path: Path) -> None:
    remote.write_token(remote.hub_home(tmp_path / "bus", URL, "bob") / remote.TOKEN_NAME, "ab_x")
    server = _hub_server(tmp_path)
    server.backend.api.hello = lambda: {"agent": "bob", "ws": "wss://ws/bus"}
    anyio.run(server.check_hub)
    assert server.bus is not None
    assert server.link.ws_url == "wss://ws/bus"


def test_a_token_readable_by_others_is_refused(tmp_path: Path) -> None:
    path = remote.hub_home(tmp_path / "bus", URL, "bob") / remote.TOKEN_NAME
    remote.write_token(path, "ab_x")
    path.chmod(0o644)
    server = _hub_server(tmp_path)
    assert "readable by others" in server.instructions()


def test_an_attachment_round_trips_through_the_bucket(
    client: Client, tmp_path: Path, blobs: FakeBlobs
) -> None:
    alice, _, _ = client("alice")
    bob, bob_store, _ = client("bob")
    source = tmp_path / "review.py"
    source.write_text("def f():\n    return 1\n")
    sent = alice.send("bob", "please review", kind="task", attachments=[source])
    bob_store.sync()
    [(attachment, path)] = bob.attachments(sent.id)
    assert path.read_bytes() == source.read_bytes()
    assert path.parent == bob_store.home / "attachments"
    assert attachment.name == "review.py"

    # A copy that rots on disk is fetched again; a bucket object that changed is refused.
    path.write_text("tampered")
    assert bob.attachments(sent.id)[0][1].read_bytes() == source.read_bytes()
    path.unlink()
    blobs.objects[f"alice/{attachment.sha256}"] = b"swapped"
    with pytest.raises(ValueError, match="another sha256"):
        bob.attachments(sent.id)
    assert not path.exists()


def test_peers_carry_the_hubs_status_and_activity(client: Client, hub: Hub) -> None:
    alice, _, _ = client("alice")
    bob, _, _ = client("bob")
    task = alice.send("bob", "do it", kind="task")
    bob.report_activity("s-bob", "working")
    peers = {p.name: p for p in alice.peers()}
    assert [t.msg_id for t in peers["bob"].status.tasks] == [task.id]
    assert peers["bob"].status.state == "offline"  # bob holds no channel
    assert hub.table.status_of("bob")[0] is not None
