"""`agent-bus web`: a local page where a human reads and answers their bus messages.

It is the same bus operations the CLI uses (`Bus.send`, `Bus.ack`), so the leak
scan, the reply rules and the rate limit apply unchanged. The server binds to
loopback only; the Host header and a per-process CSRF token guard against a
web page in the owner's browser reaching it (DNS rebinding, cross-site POST).
"""

from __future__ import annotations

import http.server
import json
import re
import secrets
import sys
import threading
import urllib.parse
from collections.abc import Callable
from typing import Any, cast

from agent_bus import config, viewer
from agent_bus.backend import open_backend
from agent_bus.bus import Bus, BusError, HubUnavailableError
from agent_bus.models import Kind, MessageEvent
from agent_bus.state import BusState
from agent_bus.store import AttachmentError
from agent_bus.voice import (
    CONTEXT_MESSAGE_CHARS,
    CONTEXT_MESSAGES,
    GLOSSARY_FILE,
    MAX_PCM_BYTES,
    NotReadyError,
    Polisher,
    Recognizer,
    Voice,
    VoiceError,
    VoiceLog,
    available,
)

LOOPBACK_HOSTS = ("127.0.0.1", "localhost")
DEFAULT_PORT = 8765
DEFAULT_PEER = "personal"
READ_SHOWN = 20
"""How many already-read messages the inbox returns after every unread one."""
MAX_BODY_BYTES = 1024 * 1024
ATTACHMENT_PATH = re.compile(r"/attachment/([0-9A-Za-z]{1,64})/(\d{1,3})")
"""`/attachment/<msg_id>/<index>`: the index-th attachment of a message, shown in its own tab."""

_NO_REPLY_KINDS = frozenset({"result", "await_human"})


def reply_kinds(message: MessageEvent) -> list[str]:
    """The kinds an answer to `message` may have; none for a message that only gets acked."""
    if message.kind in _NO_REPLY_KINDS:
        return []
    return ["text", "result"] if message.kind == "task" else ["text"]


# The Cyrillic and the Latin alphabet from their first letter.
_OPTION_ALPHABETS = (
    "абвгдежзик",
    "abcdefghij",
)
# An option marker is a single letter in parentheses, "(b)", or a letter and a closing
# parenthesis at the start of a line, "b) ...".
_OPTION_MARKER = re.compile(r"\(([а-яa-z])\)|(?m:^[ \t]*([а-яa-z])\))")  # noqa: RUF001


def answer_options(body: str) -> list[str]:
    """The lettered options a task offers, in order (for example a, b, c), or [] for none.

    The letters count as options only when they run from the alphabet's first letter
    without a gap and there are at least two of them, so a stray "(c)" in prose never
    turns the answer control into a one-option choice.
    """
    seen: list[str] = []
    for match in _OPTION_MARKER.finditer(body):
        letter = match.group(1) or match.group(2)
        if letter not in seen:
            seen.append(letter)
    for alphabet in _OPTION_ALPHABETS:
        run: list[str] = []
        for letter in alphabet:
            if letter not in seen:
                break
            run.append(letter)
        if len(run) >= 2:
            return run
    return []


TITLE_MAX = 120
SEARCH_MIN = 2
SEARCH_MAX = 200
SEARCH_LIMIT = 100
SNIPPET_WIDTH = 160
NO_INCOMING_HINT = "Ответ уйдёт новым сообщением: в этой ветке нет входящих."
RESULT_HINT = "Ответ уйдёт новым сообщением: на результат ответить нельзя."


def thread_title(messages: list[MessageEvent]) -> str:
    """The thread list's title: the first line of the opening message."""
    return messages[0].body.strip().split("\n", 1)[0].strip()[:TITLE_MAX]


def _find_folded(text: str, needle: str) -> tuple[int, int] | None:
    """Where the casefolded `needle` first occurs in `text`, in `text`'s own offsets.

    casefold can change a string's length ("ß" becomes "ss"), so the text is folded
    one character at a time and every folded position is mapped back to its source
    character; a match that starts or ends inside one character's folding widens to
    that whole character.
    """
    folded: list[str] = []
    origin: list[int] = []
    for i, ch in enumerate(text):
        piece = ch.casefold()
        folded.append(piece)
        origin.extend([i] * len(piece))
    at = "".join(folded).find(needle)
    if at < 0:
        return None
    return origin[at], origin[at + len(needle) - 1] + 1


def snippet(body: str, query: str, width: int = SNIPPET_WIDTH) -> tuple[str, str, str]:
    """`(before, hit, after)`: about `width` characters of `body` around the first match.

    Plain text with whitespace runs collapsed; a cut edge gets an ellipsis. With no
    match in the body, the hit is empty and the text is the body's start.
    """
    span = _find_folded(body, query.casefold())
    start, end = span if span is not None else (0, 0)
    context = max(0, (width - (end - start)) // 2)
    lo = max(0, start - context)
    hi = min(len(body), end + context if span is not None else width)

    def flat(text: str) -> str:
        return re.sub(r"\s+", " ", text)

    before = ("\u2026" if lo > 0 else "") + flat(body[lo:start])
    after = flat(body[end:hi]) + ("\u2026" if hi < len(body) else "")
    return before, flat(body[start:end]), after


def search_messages(
    threads: dict[str, list[MessageEvent]], query: str, limit: int = SEARCH_LIMIT
) -> tuple[list[dict[str, Any]], bool]:
    """Messages of `threads` matching the query, newest first, and whether more exist.

    A match is a case-insensitive substring of the body, sender, recipient, kind, id
    or an attachment name. The query is only ever a literal needle: nothing here
    builds a pattern from it, and the cost is linear in the text searched.
    """
    needle = query.casefold()
    found: list[tuple[MessageEvent, str]] = []
    for messages in threads.values():
        title = thread_title(messages)
        for m in messages:
            fields = [m.body, m.sender, m.to, m.kind, m.id, *(a.name for a in m.attachments or ())]
            if any(needle in f.casefold() for f in fields):
                found.append((m, title))
    found.sort(key=lambda pair: (pair[0].ts, pair[0].id), reverse=True)
    rows = []
    for m, title in found[:limit]:
        before, hit, after = snippet(m.body, query)
        rows.append(
            {
                "id": m.id,
                "thread": m.thread,
                "title": title,
                "from": m.sender,
                "to": m.to,
                "kind": m.kind,
                "time": m.ts.isoformat(),
                "snippet": before + hit + after,
                "parts": [before, hit, after],
            }
        )
    return rows, len(found) > limit


def thread_counterpart(messages: list[MessageEvent], me: str) -> str:
    """The other party of the opening message; `messages` is in log order."""
    opening = messages[0]
    return opening.to if opening.sender == me else opening.sender


def _my_results(messages: list[MessageEvent], me: str) -> set[str]:
    return {
        m.reply_to
        for m in messages
        if m.sender == me and m.kind == "result" and m.reply_to is not None
    }


def _my_remarks(messages: list[MessageEvent], me: str) -> set[str]:
    return {
        m.reply_to
        for m in messages
        if m.sender == me and m.kind == "text" and m.reply_to is not None
    }


def thread_status(messages: list[MessageEvent], me: str, acked: set[str]) -> str:
    """Open task: waiting if one is untouched, discussed if each has a text reply of mine.

    A task that is open stays so whatever earlier tasks of the thread were answered, so a
    new task in a closed thread flips it back to waiting.
    Without an open task: new while a message to me is unacked, else answered.
    """
    answered = _my_results(messages, me)
    open_tasks = [m for m in messages if m.to == me and m.kind == "task" and m.id not in answered]
    if open_tasks:
        remarks = _my_remarks(messages, me)
        return "waiting" if any(m.id not in remarks for m in open_tasks) else "discussed"
    if any(m.to == me and m.id not in acked for m in messages):
        return "new"
    return "answered"


def answered_result(messages: list[MessageEvent], me: str, task_id: str) -> MessageEvent | None:
    """My result reply to `task_id`, if any."""
    for m in messages:
        if m.sender == me and m.kind == "result" and m.reply_to == task_id:
            return m
    return None


def _say_target(messages: list[MessageEvent], me: str) -> dict[str, str]:
    incoming = [m for m in messages if m.to == me]
    if not incoming:
        return {"mode": "new", "hint": NO_INCOMING_HINT}
    latest = incoming[-1]
    if latest.kind in ("task", "text"):
        return {"mode": "reply", "reply_to": latest.id}
    return {"mode": "new", "hint": RESULT_HINT}


class WebServer(http.server.ThreadingHTTPServer):
    bus: Bus
    sync: Callable[[], object] | None
    peer: str
    hub: str | None
    csrf: str
    lock: threading.Lock
    voice: Voice | None
    daemon_threads = True


class _Handler(http.server.BaseHTTPRequestHandler):
    server: WebServer

    def log_message(self, format: str, *args: Any) -> None:
        """Silent: no request line and no body reaches any log."""

    # -- plumbing ---------------------------------------------------------

    def _send(
        self,
        status: int,
        payload: bytes,
        content_type: str,
        *,
        csp: str = "default-src 'self'",
        extra: dict[str, str] | None = None,
    ) -> None:
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(payload)))
        self.send_header("Content-Security-Policy", csp)
        for name, value in (extra or {}).items():
            self.send_header(name, value)
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Referrer-Policy", "no-referrer")
        self.end_headers()
        self.wfile.write(payload)

    def _json(self, status: int, data: object) -> None:
        self._send(status, json.dumps(data).encode(), "application/json; charset=utf-8")

    def _host_ok(self) -> bool:
        port = self.server.server_address[1]
        host = self.headers.get("Host", "")
        return host in {f"{name}:{port}" for name in LOOPBACK_HOSTS}

    def _read_json(self) -> dict[str, Any] | None:
        """The JSON object body, or None after answering 400/413 itself."""
        try:
            length = int(self.headers.get("Content-Length", ""))
        except ValueError:
            self._json(400, {"error": "Content-Length is required"})
            return None
        if length < 0:
            self._json(400, {"error": "bad Content-Length"})
            return None
        if length > MAX_BODY_BYTES:
            self.close_connection = True
            self._json(413, {"error": "request body too large"})
            return None
        try:
            data = json.loads(self.rfile.read(length))
        except (ValueError, UnicodeDecodeError):
            self._json(400, {"error": "body must be JSON"})
            return None
        if not isinstance(data, dict):
            self._json(400, {"error": "body must be a JSON object"})
            return None
        return data

    # -- routes -----------------------------------------------------------

    def do_GET(self) -> None:
        if not self._host_ok():
            self._json(403, {"error": "forbidden host"})
            return
        path = self.path.split("?", 1)[0]
        if path == "/":
            voice = "local" if self.server.voice is not None else "browser"
            page = PAGE.replace("__CSRF__", self.server.csrf).replace("__VOICE__", voice).encode()
            self._send(200, page, "text/html; charset=utf-8")
        elif path == "/app.js":
            self._send(200, APP_JS.encode(), "text/javascript; charset=utf-8")
        elif path == "/voice-worklet.js":
            self._send(200, WORKLET_JS.encode(), "text/javascript; charset=utf-8")
        elif path == "/app.css":
            self._send(200, APP_CSS.encode(), "text/css; charset=utf-8")
        elif path == "/api/inbox":
            self._guarded(self._inbox)
        elif path == "/api/threads":
            self._guarded(self._threads)
        elif path == "/api/search":
            self._search()
        elif (match := ATTACHMENT_PATH.fullmatch(path)) is not None:
            self._attachment(match.group(1), int(match.group(2)))
        else:
            self._json(404, {"error": "not found"})

    def do_POST(self) -> None:
        if not self._host_ok():
            self._json(403, {"error": "forbidden host"})
            return
        supplied = self.headers.get("X-CSRF-Token", "")
        if not secrets.compare_digest(supplied.encode(), self.server.csrf.encode()):
            self._json(403, {"error": "bad CSRF token"})
            return
        routes = {
            "/api/reply": self._reply,
            "/api/send": self._new,
            "/api/ack": self._ack,
            "/api/thread": self._thread,
            "/api/say": self._say,
        }
        path = self.path.split("?", 1)[0]
        if path.startswith("/api/voice/"):
            self._voice(path.removeprefix("/api/voice/"))
            return
        handler = routes.get(path)
        if handler is None:
            self._json(404, {"error": "not found"})
            return
        data = self._read_json()
        if data is not None:
            self._guarded(lambda: handler(data))

    # -- dictation: never under the bus lock, except to read the thread -----

    def _voice(self, action: str) -> None:
        voice = self.server.voice
        if voice is None or action not in ("start", "transcribe", "polish"):
            self._json(404, {"error": "not found"})
            return
        try:
            if action == "transcribe":
                pcm = self._read_pcm()
                if pcm is not None:
                    final = urllib.parse.urlsplit(self.path).query == "final=1"
                    self._json(200, {"text": voice.transcribe(pcm, final=final)})
                return
            data = self._read_json()
            if data is None:
                return
            if action == "start":
                voice.start()
                self._json(200, {})
                return
            draft, before = data.get("text"), data.get("before", "")
            if not isinstance(draft, str) or not draft.strip() or not isinstance(before, str):
                self._json(400, {"error": "text is required"})
                return
            thread = self._voice_context(data)
            self._json(200, {"text": voice.polish(draft, before=before[-1000:], thread=thread)})
        except NotReadyError as exc:
            self._json(200, {"pending": str(exc)})
        except VoiceError as exc:
            self._json(502, {"error": str(exc)})

    def _read_pcm(self) -> bytes | None:
        """The 16-bit samples of the body, or None after answering 400/413 itself."""
        try:
            length = int(self.headers.get("Content-Length", ""))
        except ValueError:
            length = -1
        if length > MAX_PCM_BYTES:
            self.close_connection = True
            self._json(413, {"error": "request body too large"})
            return None
        if length <= 0 or length % 2:
            self._json(400, {"error": "body must be 16-bit PCM"})
            return None
        return self.rfile.read(length)

    def _voice_context(self, data: dict[str, Any]) -> str:
        """The latest messages of the thread, or with the agent a new message is for."""
        with self.server.lock:
            _, threads = self._my_threads()
        thread, to = data.get("thread"), data.get("to")
        if isinstance(thread, str) and thread:
            messages = threads.get(thread, [])
        elif isinstance(to, str) and to:
            found = [m for t in threads.values() for m in t if to in (m.sender, m.to)]
            messages = sorted(found, key=lambda m: m.ts)
        else:
            messages = []
        return "\n".join(
            f"{m.sender}: {m.body[:CONTEXT_MESSAGE_CHARS]}" for m in messages[-CONTEXT_MESSAGES:]
        )

    def _guarded(self, action: Callable[[], None]) -> None:
        try:
            with self.server.lock:
                action()
        except _SyncError as exc:
            self._json(503, {"error": exc.name})
        except BusError as exc:
            self._json(400, {"error": str(exc)})

    def _sync(self) -> None:
        sync = self.server.sync
        if sync is not None:
            try:
                sync()
            except Exception as exc:
                raise _SyncError(type(exc).__name__) from None

    def _same_site(self) -> bool:
        """False when the browser says the request comes from another site."""
        return self.headers.get("Sec-Fetch-Site", "same-origin") in ("same-origin", "none")

    def _search(self) -> None:
        """`GET /api/search?q=`: messages of my threads that contain the query.

        Read-only JSON, so like an attachment it is refused when the browser says
        the request is cross-site.
        """
        if not self._same_site():
            self._json(403, {"error": "cross-site request"})
            return
        params = urllib.parse.parse_qs(urllib.parse.urlsplit(self.path).query)
        query = (params.get("q") or [""])[0].strip()
        if len(query) < SEARCH_MIN:
            self._json(400, {"error": f"query must be at least {SEARCH_MIN} characters"})
            return
        if len(query) > SEARCH_MAX:
            self._json(400, {"error": f"query must be at most {SEARCH_MAX} characters"})
            return
        try:
            with self.server.lock:
                self._sync()
                _, threads = self._my_threads()
                matches, truncated = search_messages(threads, query)
        except _SyncError as exc:
            self._json(503, {"error": exc.name})
            return
        except HubUnavailableError:
            self._json(503, {"error": "hub unavailable"})
            return
        self._json(200, {"query": query, "matches": matches, "truncated": truncated})

    def _attachment(self, msg_id: str, index: int) -> None:
        """One attachment of a message to or from me, rendered for a browser tab.

        It is read through `Bus.attachments`, which refuses a message I am not part
        of and hands on only bytes that match the sha256 the message names; the
        file is chosen by its position in the message, never by a name or a path.
        A page of another site can link here but never read the answer, and one
        that is not this page's own is refused when the browser says so.
        """
        if not self._same_site():
            self._json(403, {"error": "cross-site request"})
            return
        try:
            with self.server.lock:
                self._sync()
                files = self.server.bus.attachments(msg_id)
                if index >= len(files):
                    raise BusError(f"message {msg_id} has no attachment {index}")
                attachment, path = files[index]
                data = path.read_bytes()
        except _SyncError as exc:
            self._json(503, {"error": exc.name})
            return
        except HubUnavailableError:
            self._json(503, {"error": "hub unavailable"})
            return
        except (BusError, AttachmentError, OSError):
            self._json(404, {"error": "not found"})
            return
        shown = viewer.view(attachment.name, data)
        self._send(
            200,
            shown.body,
            shown.content_type,
            csp=shown.csp,
            extra={"Content-Disposition": shown.disposition, "X-Frame-Options": "DENY"},
        )

    def _backend(self) -> dict[str, str | None]:
        hub = self.server.hub
        return {"mode": "hub", "hub": hub} if hub else {"mode": "local", "hub": None}

    def _my_threads(self) -> tuple[BusState, dict[str, list[MessageEvent]]]:
        """Threads that involve me, each in log order."""
        bus = self.server.bus
        state = bus.state()
        threads: dict[str, list[MessageEvent]] = {}
        for m in sorted(state.messages.values(), key=lambda m: state.position[m.id]):
            if m.sender == bus.me or m.to == bus.me:
                threads.setdefault(m.thread, []).append(m)
        return state, threads

    def _recipients(self) -> tuple[list[str], str | None]:
        """Agents a new message may go to (never me), sorted, and the default pick: the
        configured peer when it is on the roster (where a send without ``to`` goes), else
        the first name."""
        bus = self.server.bus
        names = sorted(p.name for p in bus.peers() if p.name != bus.me)
        default = self.server.peer if self.server.peer in names else (names[0] if names else None)
        return names, default

    def _threads(self) -> None:
        self._sync()
        server = self.server
        me = server.bus.me
        state, threads = self._my_threads()
        rows = []
        for thread, messages in threads.items():
            title = thread_title(messages)
            rows.append(
                {
                    "thread": thread,
                    "counterpart": thread_counterpart(messages, me),
                    "title": title,
                    "status": thread_status(messages, me, state.acked),
                    "unread": sum(1 for m in messages if m.to == me and m.id not in state.acked),
                    "last_time": max(m.ts for m in messages).isoformat(),
                }
            )
        rows.sort(key=lambda r: str(r["last_time"]), reverse=True)
        peers, peer = self._recipients()
        self._json(
            200,
            {
                "me": me,
                "peer": peer,
                "peers": peers,
                "backend": self._backend(),
                "threads": rows,
            },
        )

    def _thread_messages(self, data: dict[str, Any]) -> list[MessageEvent]:
        thread = self._text(data, "thread")
        _, threads = self._my_threads()
        messages = threads.get(thread)
        if not messages:
            raise BusError(f"unknown thread: {thread}")
        return messages

    def _thread(self, data: dict[str, Any]) -> None:
        self._sync()
        bus = self.server.bus
        me = bus.me
        messages = self._thread_messages(data)
        acked = bus.state().acked
        for m in messages:
            if m.to == me and m.id not in acked:
                bus.ack(m.id)
        answered = _my_results(messages, me)
        tasks = [m for m in messages if m.to == me and m.kind == "task"]
        open_tasks = [m for m in tasks if m.id not in answered]
        open_task = (
            {"id": open_tasks[-1].id, "options": answer_options(open_tasks[-1].body)}
            if open_tasks
            else None
        )
        answered_task = None
        if open_task is None:
            for task in reversed(tasks):
                result = answered_result(messages, me, task.id)
                if result is not None:
                    answered_task = {"id": task.id, "answer": result.body}
                    break
        self._json(
            200,
            {
                "thread": messages[0].thread,
                "counterpart": thread_counterpart(messages, me),
                "messages": [
                    {
                        "id": m.id,
                        "kind": m.kind,
                        "from": m.sender,
                        "to": m.to,
                        "time": m.ts.isoformat(),
                        "body": m.body,
                        "html": viewer.render_markdown(m.body, breaks=True),
                        "reply_to": m.reply_to,
                        "attachments": [a.name for a in m.attachments or ()],
                        "mine": m.sender == me,
                    }
                    for m in messages
                ],
                "open_task": open_task,
                "answered_task": answered_task,
                "say": _say_target(messages, me),
            },
        )

    def _say(self, data: dict[str, Any]) -> None:
        self._sync()
        bus = self.server.bus
        body = self._text(data, "body")
        messages = self._thread_messages(data)
        target = _say_target(messages, bus.me)
        if target["mode"] == "reply":
            original = bus.state().messages[target["reply_to"]]
            sent = bus.send(to=original.sender, body=body, kind="text", reply_to=original.id)
        else:
            sent = bus.send(to=thread_counterpart(messages, bus.me), body=body, kind="text")
        self._json(200, {"id": sent.id, "mode": target["mode"]})

    def _inbox(self) -> None:
        server = self.server
        self._sync()
        me = server.bus.me
        state = server.bus.state()
        mine = state.inbox(me)
        unread = [m for m in reversed(mine) if m.id not in state.acked]
        read = [m for m in reversed(mine) if m.id in state.acked][:READ_SHOWN]
        answers: dict[str, list[MessageEvent]] = {}
        for message in sorted(state.messages.values(), key=lambda m: state.position[m.id]):
            if message.sender == me and message.reply_to is not None:
                answers.setdefault(message.reply_to, []).append(message)
        shown = [
            {
                "id": m.id,
                "kind": m.kind,
                "from": m.sender,
                "time": m.ts.isoformat(),
                "body": m.body,
                "reply_to": m.reply_to,
                "thread": m.thread,
                "attachments": [a.name for a in m.attachments or ()],
                "unread": m.id not in state.acked,
                "answerable": bool(reply_kinds(m)),
                "reply_kinds": reply_kinds(m),
                "replies": [
                    {"id": r.id, "kind": r.kind, "time": r.ts.isoformat(), "body": r.body}
                    for r in answers.get(m.id, [])
                ],
            }
            for m in [*unread, *read]
        ]
        peers, peer = self._recipients()
        self._json(
            200,
            {
                "me": me,
                "peer": peer,
                "peers": peers,
                "backend": self._backend(),
                "messages": shown,
            },
        )

    def _text(self, data: dict[str, Any], key: str) -> str:
        value = data.get(key)
        if not isinstance(value, str):
            raise BusError(f"{key} must be a string")
        return value

    def _reply(self, data: dict[str, Any]) -> None:
        msg_id = self._text(data, "msg_id")
        kind = self._text(data, "kind")
        body = self._text(data, "body")
        # On a hub an append never reaches the mirror, so the answered check needs a pull.
        self._sync()
        bus = self.server.bus
        original = bus.state().messages.get(msg_id)
        if original is None or original.to != bus.me:
            raise BusError(f"unknown message id: {msg_id}")
        if kind not in reply_kinds(original):
            raise BusError(f"kind {kind!r} is not allowed for an answer to message {msg_id}")
        everything = list(bus.state().messages.values())
        if kind == "result" and answered_result(everything, bus.me, msg_id):
            self._json(409, {"error": "already answered"})
            return
        sent = bus.send(to=original.sender, body=body, kind=cast(Kind, kind), reply_to=msg_id)
        self._json(200, {"id": sent.id})

    def _new(self, data: dict[str, Any]) -> None:
        body = self._text(data, "body")
        names = self._recipients()[0]
        if "to" in data:
            to = self._text(data, "to")
            if to == self.server.bus.me:
                raise BusError("cannot send a message to yourself")
            if to not in names:
                raise BusError(f"unknown recipient: {to}")
        elif self.server.peer in names:
            to = self.server.peer
        else:
            raise BusError("to is required: name the agent to write to")
        sent = self.server.bus.send(to=to, body=body, kind="text")
        self._json(200, {"id": sent.id})

    def _ack(self, data: dict[str, Any]) -> None:
        ids = data.get("msg_ids")
        if not isinstance(ids, list) or not all(isinstance(i, str) for i in ids):
            raise BusError("msg_ids must be a list of strings")
        acked = [msg_id for msg_id in ids if self.server.bus.ack(msg_id)]
        self._json(200, {"acked": acked})


class _SyncError(Exception):
    def __init__(self, name: str) -> None:
        super().__init__(name)
        self.name = name


def make_server(
    bus: Bus,
    *,
    host: str = "127.0.0.1",
    port: int = DEFAULT_PORT,
    sync: Callable[[], object] | None = None,
    peer: str = DEFAULT_PEER,
    hub: str | None = None,
    voice: Voice | None = None,
) -> WebServer:
    if host not in LOOPBACK_HOSTS:
        raise ValueError(f"web binds to loopback only ({', '.join(LOOPBACK_HOSTS)}), not {host!r}")
    server = WebServer((host, port), _Handler)
    server.bus = bus
    server.sync = sync
    server.peer = peer
    server.hub = hub
    server.csrf = secrets.token_urlsafe(32)
    server.lock = threading.Lock()
    server.voice = voice
    return server


def run(cfg: config.Config, *, port: int = DEFAULT_PORT) -> int:
    from agent_bus.remote import HubStore

    backend = open_backend(cfg)
    bus = Bus(
        backend.store,
        cfg.require_agent(),
        registry=backend.registry,
        rate_limit=cfg.rate_limit,
        rate_window=cfg.rate_window,
    )
    store = backend.store
    is_hub = isinstance(store, HubStore)
    sync = store.sync if isinstance(store, HubStore) else None
    hub = cfg.hub if is_hub else None
    voice = None
    if available():
        log = VoiceLog(cfg.voice_log, audio=cfg.voice_log_audio) if cfg.voice_log else None
        voice = Voice(Recognizer(), Polisher(cfg.bus_dir / GLOSSARY_FILE, log=log), log=log)
    server = make_server(bus, port=port, sync=sync, hub=hub, voice=voice)
    start = f"agent-bus web: http://127.0.0.1:{server.server_address[1]}/ as {bus.me}"
    if hub:
        print(f"{start} — hub {hub}", flush=True)
    else:
        print(f"{start} — LOCAL bus (not connected to a hub; set AGENT_BUS_HUB)", flush=True)
        print(
            "WARNING: LOCAL bus: messages stay on this machine and never reach a hub."
            " Set AGENT_BUS_HUB (or the plugin's hub_url) and restart.",
            file=sys.stderr,
            flush=True,
        )
    if voice is not None and cfg.voice_log is not None:
        what = "text and SOUND of" if cfg.voice_log_audio else "text of"
        print(f"dictation log: {cfg.voice_log} ({what} all you dictate)", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
        if voice is not None:
            voice.stop()
    return 0


PAGE = """<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="csrf" content="__CSRF__">
<meta name="voice" content="__VOICE__">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>agent-bus</title>
<link rel="stylesheet" href="/app.css">
</head>
<body>
<main id="app"></main>
<script src="/app.js"></script>
</body>
</html>
"""

WORKLET_JS = """\
// Hands the microphone's samples to the page in 20 ms frames.
class Frames extends AudioWorkletProcessor {
  constructor() { super(); this.frame = new Float32Array(320); this.size = 0; }
  process(inputs) {
    const input = inputs[0] && inputs[0][0];
    if (!input) return true;
    for (let i = 0; i < input.length; i++) {
      this.frame[this.size++] = input[i];
      if (this.size === this.frame.length) {
        this.port.postMessage(this.frame.slice());
        this.size = 0;
      }
    }
    return true;
  }
}
registerProcessor('frames', Frames);
"""

APP_CSS = """\
html, body { height: 100%; overflow: hidden; }
body { font: 15px/1.4 system-ui, sans-serif; margin: 0; background: #f6f6f4; color: #1b1b1b; }
main { display: flex; flex-direction: column; height: 100vh; box-sizing: border-box;
  padding: .6rem .8rem; }
h1 { font-size: 1.2rem; margin: 0 0 .5rem; }
.card { background: #fff; border: 1px solid #d8d8d4; border-radius: 6px; padding: .6rem .8rem;
  margin-bottom: .7rem; }
.meta { color: #555; font-size: .85rem; margin-bottom: .3rem; }
.body { overflow-wrap: break-word; }
.body > :first-child { margin-top: 0; }
.body > :last-child { margin-bottom: 0; }
.body p, .body ul, .body ol, .body pre, .body blockquote, .body table { margin: 0 0 .5rem; }
.body h1, .body h2, .body h3, .body h4, .body h5, .body h6 { font-size: 1rem; line-height: 1.3;
  margin: .8rem 0 .3rem; }
.body h1 { font-size: 1.2rem; }
.body h2 { font-size: 1.1rem; }
.body ul, .body ol { padding-left: 1.5rem; }
.body li > ul, .body li > ol { margin: 0; }
.body code, .body pre { font: .87em/1.45 ui-monospace, SFMono-Regular, Menlo, Consolas, monospace; }
.body code { background: rgba(0, 0, 0, .07); padding: .1em .3em; border-radius: 4px; }
.body pre { background: rgba(0, 0, 0, .06); padding: .5rem .7rem; border-radius: 6px;
  overflow-x: auto; }
.body pre code { background: none; padding: 0; font-size: 1em; }
.body blockquote { padding-left: .7rem; color: #555; border-left: 3px solid #b8b8b2; }
.body table { border-collapse: collapse; display: block; overflow-x: auto; }
.body th, .body td { border: 1px solid #c8c8c2; padding: .2rem .5rem; text-align: left; }
.body th { background: rgba(0, 0, 0, .05); }
.body .al-center { text-align: center; }
.body .al-right { text-align: right; }
.body hr { border: 0; border-top: 1px solid #c8c8c2; margin: .7rem 0; }
.body a { color: #1d4ed8; }
.compose-label select { font: inherit; max-width: 60%; min-width: 0; }
.row { display: flex; gap: .5rem; margin-top: .5rem; align-items: flex-start; }
.panes { display: flex; gap: .8rem; align-items: stretch; flex: 1 1 auto; min-height: 0; }
.list { flex: 0 0 340px; min-width: 0; overflow-y: auto; }
.detail { flex: 1 1 0; min-width: 0; min-height: 0; display: flex; flex-direction: column;
  background: #fff; border: 1px solid #d8d8d4; border-radius: 6px; }
.detail-head { flex: 0 0 auto; padding: .5rem .8rem; min-width: 0;
  border-bottom: 1px solid #d8d8d4; }
.detail-title { font-size: 1.05rem; overflow: hidden; text-overflow: ellipsis;
  white-space: nowrap; min-width: 0; }
.detail-empty { flex: 1 1 auto; display: flex; align-items: center; justify-content: center;
  color: #777; }
.reply { flex: 0 0 auto; border-top: 1px solid #d8d8d4; padding: .5rem .8rem; background: #fafaf8; }
.reply .row { margin-top: .4rem; }
.thread { border-bottom: 1px solid #e3e3df; padding: .4rem .6rem; cursor: pointer; min-width: 0; }
.thread:hover { background: #ececE8; }
.list .card { position: sticky; bottom: 0; margin: 0; border-radius: 0; }
.thread.selected { background: #dbe8ff; }
.thread .title { font-weight: 400; font-size: 15px; overflow: hidden; text-overflow: ellipsis;
  white-space: nowrap; min-width: 0; }
.thread .meta { margin: 0; }
.badge { font-size: .75rem; border-radius: 9px; padding: 0 .5rem; background: #e5e5e0; }
.badge.waiting { background: #fde7c3; }
.badge.new { background: #cfe0ff; }
.badge.discussed { background: #e3d5f7; }
.filters { position: sticky; top: 0; z-index: 1; display: flex; gap: .3rem; flex-wrap: wrap;
  padding: .2rem 0 .4rem; background: #f6f6f4; }
.filters button { padding: .15rem .6rem; border-radius: 9px; border: 1px solid #c8c8c2;
  background: #fff; font-size: .85rem; }
.filters button.active { background: #2563eb; border-color: #2563eb; color: #fff; }
.unread-count { font-size: .75rem; font-weight: 700; color: #fff; background: #2563eb;
  border-radius: 9px; padding: 0 .4rem; margin-left: .3rem; }
.msgs { flex: 1 1 auto; min-height: 0; overflow-y: auto; display: flex; flex-direction: column;
  gap: .6rem; padding: .6rem .8rem; }
.msg { max-width: 70%; align-self: flex-start; min-width: 0; }
.msg.mine { align-self: flex-end; }
.msg .bubble { background: #f0f0ec; border: 1px solid #d8d8d4; border-radius: 10px;
  padding: .4rem .6rem; }
.msg.mine .bubble { background: #dbe8ff; border-color: #b6c8e8; }
.msg .meta { font-size: .75rem; margin: .1rem .3rem 0; }
.msg .kind { color: #777; font-size: .75rem; }
/* The page never scrolls at any width: below 800px the list stacks over the thread, both
   still scroll inside their own boxes, and the reply area stays pinned under the history. */
@media (max-width: 800px) {
  .panes { flex-direction: column; }
  .list { flex: 0 0 auto; max-height: 30vh; }
  .detail { flex: 1 1 0; min-height: 0; }
  .msg { max-width: 90%; }
}
textarea { width: 100%; min-height: 3.5rem; font: inherit; box-sizing: border-box; }
.banner-local { background: #b00020; color: #fff; padding: .6rem .8rem; border-radius: 6px;
  margin: 0 0 .7rem; font-weight: 600; }
.hub { color: #555; font-size: .85rem; margin: 0 0 .5rem; }
.error { color: #b00020; margin: .4rem 0; white-space: pre-wrap; }
button { font: inherit; padding: .3rem .8rem; cursor: pointer; }
.row label { display: inline-flex; align-items: center; gap: .25rem; margin-right: .6rem; }
.voice { display: inline-flex; align-items: center; gap: .3rem; }
.mic.recording { background: #d32f2f; border-color: #d32f2f; color: #fff; }
.voice-lang { font-size: .75rem; padding: .3rem .4rem; }
.voice-note { font-size: .75rem; color: #666; }
.listhead { position: sticky; top: 0; z-index: 1; background: #f6f6f4; }
.search { width: 100%; box-sizing: border-box; font: inherit; font-size: 16px;
  padding: .3rem .5rem; margin: .1rem 0 .3rem; border: 1px solid #c8c8c2; border-radius: 6px; }
.hit { border-bottom: 1px solid #e3e3df; padding: .4rem .6rem; cursor: pointer; min-width: 0; }
.hit:hover { background: #ececE8; }
.hit .snippet { white-space: pre-wrap; word-break: break-word; }
mark { background: #ffe58a; color: inherit; border-radius: 2px; }
.msg.flash .bubble { animation: flash 1.8s ease-out; }
@keyframes flash { 0%, 60% { background: #ffe58a; } }
"""

APP_JS = """\
(() => {
  const csrf = document.querySelector('meta[name="csrf"]').content;
  const root = document.getElementById('app');
  // A Да/Нет answer is sent only after this many seconds without a cancel.
  const COUNTDOWN_SECONDS = 5;
  const CLOSE_BODY = 'закрыт без ответа';
  const statusText = {
    waiting: 'ждёт ответа', discussed: 'обсуждается', new: 'новое', answered: 'отвечено',
  };
  // The list shows these statuses until a filter button is pressed ('' is that default).
  const DEFAULT_VIEW = ['waiting', 'new', 'discussed'];
  // [key, label, statuses it shows; null shows everything]
  const FILTERS = [
    ['waiting', 'ждут ответа', ['waiting', 'discussed']],
    ['new', 'новые', ['new']],
    ['all', 'все', null],
  ];

  // Drafts and the filter live in sessionStorage; a blocked or full storage only means
  // they are not remembered.
  const draftGet = (key) => {
    try { return sessionStorage.getItem(key) || ''; } catch (e) { return ''; }
  };
  const draftPut = (key, value) => {
    try {
      if (value) sessionStorage.setItem(key, value);
      else sessionStorage.removeItem(key);
    } catch (e) { /* storage unavailable */ }
  };
  const draftDrop = (key) => {
    try { sessionStorage.removeItem(key); } catch (e) { /* storage unavailable */ }
  };
  const storedFilter = () => {
    const key = draftGet('filter');
    return FILTERS.some((f) => f[0] === key) ? key : '';
  };

  // --- voice: begin ---
  const VOICE_LANGS = ['ru-RU', 'en-US'];
  const VOICE_NOTE = 'Chrome sends audio to Google for recognition';
  const voiceRecognizer = (win) => win.SpeechRecognition || win.webkitSpeechRecognition || null;
  const voiceLangOf = (store) => {
    try {
      const lang = store.get('voiceLang');
      return VOICE_LANGS.includes(lang) ? lang : 'ru-RU';
    } catch (e) { return 'ru-RU'; }
  };
  const voiceMerge = (prefix, finalText, interim, suffix) => {
    const spoken = finalText + interim;
    const sep = prefix && prefix === prefix.trimEnd() && spoken ? ' ' : '';
    const join = finalText && interim && finalText === finalText.trimEnd()
      && interim === interim.trimStart() ? ' ' : '';
    const inserted = finalText + join + interim;
    return {
      value: prefix + sep + inserted + suffix,
      caret: prefix.length + sep.length + inserted.length,
    };
  };
  // One recognition at a time: the active session is module-level. A session that is
  // ended from outside (voiceStopAll, voiceStopIn, voiceSettle) is dead at once: its
  // late result/end events from the browser never touch the field again.
  let voiceActive = null;
  const voiceStopAll = () => {
    const session = voiceActive;
    if (session) session.end(false);
  };
  // Ends the active session only if its field sits inside root (a box about to be replaced).
  const voiceStopIn = (root) => {
    const session = voiceActive;
    if (!session || !root || !root.contains || !root.contains(session.field)) return;
    session.end(false);
  };
  // Ends the active session of this field now, keeping its final text and dropping the
  // interim, so the caller reads the field's value as it will be sent.
  const voiceSettle = (field) => {
    const session = voiceActive;
    if (session && session.field === field) session.end(true);
  };
  const micFor = (field, deps) => {
    const doc = deps.doc;
    const box = doc.createElement('span');
    box.className = 'voice';
    const mic = doc.createElement('button');
    mic.className = 'mic';
    mic.type = 'button';
    mic.textContent = '🎤';
    const toggle = doc.createElement('button');
    toggle.className = 'voice-lang';
    toggle.type = 'button';
    const note = doc.createElement('span');
    note.className = 'voice-note';
    box.append(mic, toggle, note);
    const langText = () => (voiceLangOf(deps.store) === 'en-US' ? 'EN' : 'RU');
    toggle.textContent = langText();

    if (!voiceRecognizer(deps.win)) {
      const msg = 'Голосовой ввод недоступен в этом браузере';
      mic.disabled = true;
      mic.title = msg;
      note.textContent = msg;
      toggle.style.display = 'none';
      return box;
    }
    mic.title = 'Голосовой ввод (' + VOICE_NOTE + ')';

    toggle.addEventListener('click', () => {
      const next = voiceLangOf(deps.store) === 'ru-RU' ? 'en-US' : 'ru-RU';
      try { deps.store.set('voiceLang', next); } catch (e) { /* not remembered */ }
      toggle.textContent = next === 'en-US' ? 'EN' : 'RU';
    });

    let session = null;
    const leave = () => {
      mic.className = 'mic';
      mic.setAttribute('aria-pressed', 'false');
    };
    const notify = () => {
      try {
        field.dispatchEvent(new deps.win.Event('input', { bubbles: true }));
      } catch (e) { /* no Event constructor */ }
    };
    const show = (s, interim) => {
      const merged = voiceMerge(s.prefix, s.finalText, interim, s.suffix);
      field.value = merged.value;
      if (field.setSelectionRange) {
        try { field.setSelectionRange(merged.caret, merged.caret); } catch (e) { /* ignore */ }
      }
      notify();
    };
    const release = (s) => {
      if (voiceActive === s) voiceActive = null;
      if (session === s) session = null;
    };

    const start = () => {
      voiceStopAll();
      let r;
      try {
        const Rec = voiceRecognizer(deps.win);
        r = new Rec();
        r.lang = voiceLangOf(deps.store);
        r.continuous = true;
        r.interimResults = true;
      } catch (e) {
        note.textContent = 'Ошибка распознавания: ' + (e && e.message ? e.message : e);
        return;
      }
      const length = field.value.length;
      const from = field.selectionStart == null ? length : field.selectionStart;
      const to = field.selectionEnd == null ? length : field.selectionEnd;
      const s = {
        field: field, dead: false,
        prefix: field.value.slice(0, from), suffix: field.value.slice(to),
        finalText: '', interim: '', errored: false,
        stop: () => r.stop(),
        end: (commit) => {
          if (s.dead) return;
          s.dead = true;
          try { r.stop(); } catch (e) { /* already stopped */ }
          try { if (r.abort) r.abort(); } catch (e) { /* already stopped */ }
          if (commit) show(s, '');
          leave();
          if (!s.errored) note.textContent = '';
          release(s);
        },
      };
      r.onresult = (ev) => {
        if (s.dead || field.isConnected === false) return;
        let interim = '';
        for (let i = ev.resultIndex; i < ev.results.length; i++) {
          const res = ev.results[i];
          if (res.isFinal) s.finalText += res[0].transcript;
          else interim += res[0].transcript;
        }
        s.interim = interim;
        show(s, interim);
      };
      r.onerror = (ev) => {
        if (s.dead) return;
        const code = ev && ev.error;
        s.errored = true;
        if (code === 'not-allowed' || code === 'service-not-allowed') {
          mic.disabled = true;
          note.textContent = 'Нет доступа к микрофону';
        } else if (code === 'no-speech') {
          note.textContent = 'Речь не распознана';
        } else {
          note.textContent = 'Ошибка распознавания: ' + code;
        }
        leave();
        release(s);
      };
      r.onend = () => {
        if (s.dead) return;
        s.dead = true;
        if (field.isConnected !== false) show(s, '');
        leave();
        if (!s.errored) note.textContent = '';
        release(s);
      };
      session = s;
      voiceActive = s;
      mic.className = 'mic recording';
      mic.setAttribute('aria-pressed', 'true');
      note.textContent = 'Запись… (Esc — стоп)';
      try {
        r.start();
      } catch (e) {
        leave();
        release(s);
        note.textContent = 'Ошибка распознавания: ' + (e && e.message ? e.message : e);
      }
    };

    mic.addEventListener('click', () => {
      if (session) {
        try { session.stop(); } catch (e) { /* already stopped */ }
      } else {
        start();
      }
    });
    field.addEventListener('keydown', (ev) => {
      if (ev.key === 'Escape' && session) {
        ev.preventDefault();
        try { session.stop(); } catch (e) { /* already stopped */ }
      }
    });
    return box;
  };

  // Local dictation: the page cuts the sound into phrases, the server recognizes the
  // current one again and again (its draft), and corrects it once it is complete.
  const VOICE_RATE = 16000;
  const VOICE_PARTIAL_MS = 600;
  // Cuts 20 ms frames into phrases at pauses. A phrase starts a little before the first
  // loud frame and ends after 1 s of quiet, or at 20 s in its quietest late frame.
  const voiceSplitter = () => {
    // Fewer loud frames than SPEECH are a click; the recognizer hears a word in one, and
    // in the first sounds of a phrase too, hence no draft before DRAFT of them.
    const LEAD = 30, HOLD = 50, LONGEST = 1000, LATE = 250, SPEECH = 6, DRAFT = 15;
    let frames = [], levels = [], quiet = 0, loud = 0, pushed = 0;
    // The room's noise: the quietest 0.1 s of the last 3 s. Chrome raises a quiet
    // microphone, so the same room can be several times louder than on a recording.
    let recent = [], hush = [];
    // Steady noise is not a phrase, however loud: a voice rises well above the
    // quietest tenth of its own recording.
    const voiced = (count) => {
      const low = [...levels].sort((x, y) => x - y)[Math.floor(levels.length / 10)];
      return levels.filter((x) => x > Math.max(low * 3, 0.0015)).length >= count;
    };
    const take = (count) => {
      const phrase = frames.slice(0, count);
      // Its place in the sound: how long the pause before it was.
      phrase.from = pushed - frames.length;
      frames = frames.slice(count);
      levels = levels.slice(count);
      quiet = 0;
      loud = 0;
      return phrase;
    };
    return {
      // The finished phrase, or null.
      push: (frame) => {
        let sum = 0;
        for (let i = 0; i < frame.length; i++) sum += frame[i] * frame[i];
        const level = Math.sqrt(sum / frame.length);
        recent = recent.concat(level).slice(-5);
        hush = hush.concat(recent.reduce((x, y) => x + y, 0) / recent.length).slice(-150);
        const floor = Math.min(0.015, ...hush);
        const speech = level > Math.max(floor * 2.2, 0.0015);
        frames.push(frame);
        pushed++;
        levels.push(level);
        quiet = speech ? 0 : quiet + 1;
        if (speech) loud++;
        if (loud < SPEECH && quiet >= LEAD) {
          loud = 0;
          frames = frames.slice(-LEAD);
          levels = levels.slice(-LEAD);
          return null;
        }
        if (loud >= SPEECH && quiet >= HOLD) {
          const real = voiced(SPEECH);
          const phrase = take(frames.length);
          return real ? phrase : null;
        }
        if (frames.length < LONGEST) return null;
        let at = LONGEST - LATE;
        for (let i = at; i < LONGEST; i++) if (levels[i] < levels[at]) at = i;
        const phrase = take(at + 1);
        loud = SPEECH;
        return phrase;
      },
      current: () => (loud >= DRAFT && voiced(DRAFT) ? frames.slice() : null),
      rest: () => (loud >= SPEECH && voiced(SPEECH) ? take(frames.length) : null),
    };
  };
  // A pause to think cuts a sentence in two. A phrase that follows within VOICE_JOIN
  // frames of the one before it (about 2.5 s of quiet, with the quiet inside both) is
  // recognized again together with it, unless that is over 20 s of sound.
  const VOICE_JOIN = 45, VOICE_LONGEST = 1000;
  const voiceJoined = (one, two) => {
    if (two.from - (one.from + one.span) > VOICE_JOIN) return null;
    if (one.frames.length + two.frames.length > VOICE_LONGEST) return null;
    return one.frames.concat(two.frames);
  };
  // Recognized together, a short "да" may vanish: then the pieces stay as they were.
  const voiceWhole = (joined, one, two) => {
    const words = (text) => (text.match(/[\\p{L}\\p{N}]+/gu) || []).length;
    return words(joined) >= words(one) + words(two);
  };
  const voicePcm = (frames) => {
    const size = frames.reduce((n, f) => n + f.length, 0);
    const view = new DataView(new ArrayBuffer(size * 2));
    let at = 0;
    for (const frame of frames) {
      for (let i = 0; i < frame.length; i++, at += 2) {
        view.setInt16(at, Math.max(-1, Math.min(1, frame[i])) * 32767, true);
      }
    }
    return view.buffer;
  };
  // Phrases inside a field the user may edit meanwhile: each keeps its place, and one
  // the user has touched is never replaced again.
  const voiceText = (field, notify) => {
    const spans = [];
    const caretAt = field.selectionStart == null ? field.value.length : field.selectionStart;
    const caretTo = field.selectionEnd == null ? field.value.length : field.selectionEnd;
    let last = field.value.slice(0, caretAt) + field.value.slice(caretTo);
    let tail = caretAt;
    const write = (from, to, text) => {
      const move = (at) => (at >= to ? at + text.length - (to - from)
        : at > from ? from + text.length : at);
      const start = field.selectionStart == null ? last.length : field.selectionStart;
      const end = field.selectionEnd == null ? last.length : field.selectionEnd;
      last = last.slice(0, from) + text + last.slice(to);
      field.value = last;
      if (field.setSelectionRange) {
        try { field.setSelectionRange(move(start), move(end)); } catch (e) { /* ignore */ }
      }
      notify();
    };
    if (caretTo > caretAt) {
      field.value = last;
      if (field.setSelectionRange) {
        try { field.setSelectionRange(caretAt, caretAt); } catch (e) { /* ignore */ }
      }
      notify();
    }
    return {
      add: () => {
        const span = { from: tail, to: tail, touched: false };
        spans.push(span);
        return span;
      },
      put: (span, text) => {
        if (span.touched) return;
        const { from, to } = span;
        const full = text && from > 0 && !/\\s/.test(last[from - 1]) ? ' ' + text : text;
        if (last.slice(from, to) === full) return;
        const by = full.length - (to - from);
        // The places move first: the write tells the field's listeners.
        for (const s of spans) if (s !== span && s.from >= to) { s.from += by; s.to += by; }
        if (tail >= to) tail += by;
        span.to = to + by;
        write(from, to, full);
      },
      before: (span) => last.slice(0, span.from),
      // Whether both are as dictated, with nothing typed between them.
      adjacent: (one, two) => !one.touched && !two.touched && one.to === two.from,
      // The user's own edit: shift what is after it, let go of what it touches.
      edited: () => {
        const now = field.value;
        if (now === last) return;
        let a = 0;
        while (a < last.length && a < now.length && last[a] === now[a]) a++;
        let b = 0;
        while (b < last.length - a && b < now.length - a
          && last[last.length - 1 - b] === now[now.length - 1 - b]) b++;
        const end = last.length - b;
        const by = now.length - last.length;
        const moved = (at) => (at >= end ? at + by : Math.min(at, a));
        for (const s of spans) {
          if (s.from < s.to && a < s.to && end > s.from) s.touched = true;
          // What is typed right after a phrase is not a part of it.
          const to = a === end && s.to === end ? s.to : moved(s.to);
          s.from = moved(s.from);
          s.to = Math.max(s.from, to);
        }
        tail = moved(tail);
        last = now;
      },
    };
  };
  const voiceMicrophone = async (win, onFrame) => {
    const stream = await win.navigator.mediaDevices.getUserMedia({
      audio: {
        channelCount: 1, echoCancellation: false, noiseSuppression: false, autoGainControl: true,
      },
    });
    const context = new win.AudioContext({ sampleRate: VOICE_RATE });
    const close = () => {
      stream.getTracks().forEach((t) => t.stop());
      context.close();
    };
    try {
      await context.audioWorklet.addModule('/voice-worklet.js');
      const node = new win.AudioWorkletNode(context, 'frames');
      node.port.onmessage = (ev) => onFrame(ev.data);
      context.createMediaStreamSource(stream).connect(node);
    } catch (e) {
      close();
      throw e;
    }
    return close;
  };
  // deps: win, doc, post(path, body) -> JSON, where() -> {thread} or {to},
  // microphone(onFrame) -> a function that closes it.
  const localMicFor = (field, deps) => {
    const doc = deps.doc;
    const box = doc.createElement('span');
    box.className = 'voice';
    const mic = doc.createElement('button');
    mic.className = 'mic';
    mic.type = 'button';
    mic.textContent = '🎤';
    mic.title = 'Голосовой ввод: распознавание на этом компьютере, правка через Claude Code';
    const note = doc.createElement('span');
    note.className = 'voice-note';
    box.append(mic, note);
    const RECORDING = 'Запись… (Esc — стоп)';
    const notify = () => {
      try {
        field.dispatchEvent(new deps.win.Event('input', { bubbles: true }));
      } catch (e) { /* no Event constructor */ }
    };
    const pause = (ms) => new Promise((done) => { deps.win.setTimeout(done, ms); });
    let session = null;

    const start = () => {
      voiceStopAll();
      const text = voiceText(field, notify);
      const splitter = voiceSplitter();
      const where = deps.where();
      const queue = [];
      let span = text.add();
      // The last complete phrase, which the next one may continue.
      let latest = null;
      let busy = false, closeMic = null, polishing = 0, problem = '';
      const s = { field: field, dead: false, stopped: false };
      const show = () => {
        if (session !== s) return;
        note.textContent = problem || (!s.stopped ? RECORDING
          : busy || queue.length ? 'Распознаю…' : polishing ? 'Правлю…' : '');
      };
      // A phrase the user has edited stays theirs; what is said next is a new one.
      const onInput = () => {
        text.edited();
        if (!span.touched || s.stopped) return;
        splitter.rest();
        span = text.add();
      };
      field.addEventListener('input', onInput);
      const release = () => {
        field.removeEventListener('input', onInput);
        if (voiceActive === s) voiceActive = null;
        if (session === s) session = null;
      };
      const finish = () => {
        if (s.stopped && !busy && !queue.length && !polishing && !s.dead) {
          show();
          s.dead = true;
          release();
        }
      };
      const silence = () => {
        s.stopped = true;
        mic.className = 'mic';
        mic.setAttribute('aria-pressed', 'false');
        if (closeMic) closeMic();
        closeMic = null;
      };
      const fail = (message) => {
        problem = message;
        silence();
        show();
        s.dead = true;
        release();
      };
      // While the model loads the same sound is sent again; nothing spoken is lost.
      const recognize = async (frames, final) => {
        for (;;) {
          const got = await deps.post(
            '/api/voice/transcribe' + (final ? '?final=1' : ''), voicePcm(frames));
          if (s.dead) return '';
          if (got.pending === undefined) return got.text;
          note.textContent = (s.stopped ? 'Жду модель' : 'Запись…') + ' (' + got.pending + ')';
          await pause(400);
          if (s.dead) return '';
        }
      };
      const polish = async (part, draft) => {
        polishing++;
        const turn = part.turn = (part.turn || 0) + 1;
        try {
          const got = await deps.post('/api/voice/polish',
            Object.assign({ text: draft, before: text.before(part) }, where));
          // The phrase may have been continued meanwhile: then this is about the old one.
          if (part.turn === turn) {
            if (!s.dead) text.put(part, got.text);
            problem = '';
          }
        } catch (e) {
          if (part.turn === turn) problem = 'Оставлен черновик: ' + e.message;
        }
        polishing--;
        if (!s.dead) { show(); finish(); }
      };
      const pump = async () => {
        if (busy || s.dead) return;
        const done = queue.shift();
        const frames = done ? done.frames : s.stopped ? null : splitter.current();
        if (!frames) { finish(); return; }
        busy = true;
        let part = done ? done.part : span;
        try {
          let draft = await recognize(frames, !!done);
          if (s.dead) return;
          const one = latest;
          const both = done && draft && one && text.adjacent(one.part, part)
            ? voiceJoined(one, done) : null;
          if (both) {
            const joined = await recognize(both, true);
            if (s.dead) return;
            if (text.adjacent(one.part, part) && voiceWhole(joined, one.draft, draft)) {
              text.put(part, '');
              part = one.part;
              // A correction of the first piece alone is late now.
              part.turn = (part.turn || 0) + 1;
              draft = joined;
              done.span += done.from - one.from;
              done.from = one.from;
              done.frames = both;
            }
          }
          if (done && draft) latest = Object.assign(done, { part, draft });
          text.put(part, draft);
          show();
          if (done && draft && !part.touched) polish(part, draft);
        } catch (e) {
          if (!s.dead) fail('Ошибка распознавания: ' + e.message);
          return;
        } finally {
          busy = false;
        }
        show();
        if (queue.length || s.stopped) pump();
      };
      const complete = (frames) => {
        queue.push({ frames, from: frames.from, span: frames.length, part: span });
        span = text.add();
        pump();
      };
      s.stop = () => {
        if (s.stopped) return;
        silence();
        const rest = splitter.rest();
        if (rest) complete(rest);
        show();
        pump();
      };
      // The text on the page stays as it is, a draft included.
      s.end = () => {
        if (s.dead) return;
        s.dead = true;
        silence();
        note.textContent = '';
        release();
      };
      session = s;
      voiceActive = s;
      mic.className = 'mic recording';
      mic.setAttribute('aria-pressed', 'true');
      note.textContent = RECORDING;
      deps.post('/api/voice/start', {}).catch(() => { /* the first phrase reports it */ });
      let heard = 0;
      deps.microphone((frame) => {
        if (s.stopped || s.dead) return;
        const phrase = splitter.push(frame);
        if (phrase) complete(phrase);
        else if (++heard * 20 >= VOICE_PARTIAL_MS) { heard = 0; pump(); }
      }).then((close) => {
        if (s.stopped || s.dead) close();
        else closeMic = close;
      }, (e) => {
        if (s.dead) return;
        fail(e && e.name === 'NotAllowedError' ? 'Нет доступа к микрофону'
          : 'Микрофон недоступен: ' + (e && e.message ? e.message : e));
      });
    };

    mic.addEventListener('click', () => {
      if (session && !session.stopped) session.stop();
      else start();
    });
    field.addEventListener('keydown', (ev) => {
      if (ev.key === 'Escape' && session && !session.stopped) {
        ev.preventDefault();
        session.stop();
      }
    });
    return box;
  };
  // --- voice: end ---

  const voicePost = async (path, body) => {
    const sound = body instanceof ArrayBuffer;
    const response = await fetch(path, {
      method: 'POST',
      headers: {
        'Content-Type': sound ? 'application/octet-stream' : 'application/json',
        'X-CSRF-Token': csrf,
      },
      body: sound ? body : JSON.stringify(body),
    });
    const got = await response.json();
    if (!response.ok) throw new Error(got.error || 'ошибка ' + response.status);
    return got;
  };

  // Voice input is optional: a failure to build it leaves the box without a mic.
  const micOf = (field, where) => {
    try {
      if (document.querySelector('meta[name="voice"]').content === 'local') {
        return localMicFor(field, {
          win: window, doc: document, where, post: voicePost,
          microphone: (onFrame) => voiceMicrophone(window, onFrame),
        });
      }
      return micFor(field, {
        win: window, doc: document,
        store: {
          get: (k) => sessionStorage.getItem(k),
          set: (k, v) => sessionStorage.setItem(k, v),
        },
      });
    } catch (e) { return null; }
  };

  const state = {
    data: null, view: null, selected: null, error: '',
    choice: '', choiceFor: null, newTo: '', peersKey: null, say: '', newBody: draftGet('compose'),
    answerText: '', pending: null, sending: null, filter: storedFilter(),
    shownThread: null, msgsSig: '', msgsThread: null, replyKey: '', backendKey: '',
  };

  const el = (tag, attrs, ...children) => {
    const node = document.createElement(tag);
    for (const [key, value] of Object.entries(attrs || {})) {
      if (key === 'class') node.className = value;
      else node[key] = value;
    }
    for (const child of children) {
      node.append(typeof child === 'string' ? document.createTextNode(child) : child);
    }
    return node;
  };

  const call = async (path, payload) => {
    const options = payload === undefined
      ? { cache: 'no-store' }
      : {
          method: 'POST',
          headers: { 'Content-Type': 'application/json', 'X-CSRF-Token': csrf },
          body: JSON.stringify(payload),
        };
    const response = await fetch(path, options);
    let data = {};
    try { data = await response.json(); } catch (e) { data = {}; }
    if (!response.ok) throw new Error(data.error || ('HTTP ' + response.status));
    return data;
  };

  const act = async (path, payload, done) => {
    try {
      const result = await call(path, payload);
      state.error = '';
      state.sending = null;
      if (done) done(result);
      if (state.selected) await openThread(state.selected);
      else await load();
    } catch (e) {
      state.sending = null;
      state.error = String(e.message || e);
      render();
    }
  };

  const openThread = async (thread) => {
    try {
      const view = await call('/api/thread', { thread: thread });
      if (state.selected !== thread) {
        state.choice = '';
        state.say = draftGet('draft:' + thread);
        voiceStopIn(detailPane);
        stopCountdown();
      }
      state.selected = thread;
      state.view = view;
      state.error = '';
    } catch (e) {
      state.error = String(e.message || e);
    }
    await load();
  };

  const fetchList = async () => {
    try {
      state.data = await call('/api/threads');
      state.error = '';
    } catch (e) {
      state.error = String(e.message || e);
    }
  };

  // An explicit action (open, send, answer): fetch the list and rebuild everything,
  // the reply area included.
  const load = async () => {
    await fetchList();
    render();
  };

  // A poll tick never touches the reply area, the compose box or a text field: it
  // refreshes the thread list, the message list and the badges and hints only.
  const refreshList = async () => {
    await fetchList();
    updateChrome();
    updateList();
    if (state.view) updateHead(state.view);
  };

  // One tick: list, then (only when a thread is open) that thread's view, which acks
  // its new messages because they are on screen; the list is read again so the open
  // thread's badge shows the ack. A failed thread call keeps the old view. The reply
  // area is rebuilt only when the open task or the answered state changed.
  const poll = async () => {
    const thread = state.selected;
    await refreshList();
    if (!thread || state.selected !== thread) return;
    try {
      const view = await call('/api/thread', { thread: thread });
      if (state.selected !== thread) return;
      state.view = view;
      if (!view.open_task) state.choice = '';
      if (!view.open_task) stopCountdown();
    } catch (e) {
      state.error = String(e.message || e);
      showError();
      return;
    }
    updateDetail(false);
    await refreshList();
  };

  const visibleStatuses = () => {
    const entry = FILTERS.find((f) => f[0] === state.filter);
    return entry ? entry[2] : DEFAULT_VIEW;
  };

  const setFilter = (key) => {
    state.filter = state.filter === key ? '' : key;
    draftPut('filter', state.filter);
    updateList();
  };

  const threadRow = (t) => {
    const node = el('div', { class: 'thread' + (t.thread === state.selected ? ' selected' : '') });
    node.append(el('div', { class: 'title' }, t.title || '(без текста)'));
    const meta = el('div', { class: 'meta' }, t.counterpart + ' ');
    meta.append(el('span', { class: 'badge ' + t.status }, statusText[t.status] || t.status));
    if (t.unread > 0) meta.append(el('span', { class: 'unread-count' }, String(t.unread)));
    node.append(meta);
    node.addEventListener('click', () => openThread(t.thread));
    return node;
  };

  // A message time in the viewer's local zone: HH:MM today, DD.MM HH:MM earlier this
  // year, DD.MM.YYYY HH:MM before that; an unparsable time is shown as sent.
  const shortTime = (iso, now = new Date()) => {
    const t = new Date(iso);
    if (isNaN(t.getTime())) return String(iso);
    const two = (n) => String(n).padStart(2, '0');
    const hm = two(t.getHours()) + ':' + two(t.getMinutes());
    if (t.toDateString() === now.toDateString()) return hm;
    const dm = two(t.getDate()) + '.' + two(t.getMonth() + 1);
    return (t.getFullYear() === now.getFullYear() ? dm : dm + '.' + t.getFullYear()) + ' ' + hm;
  };

  // A message's Markdown, rendered by the server: every character of the body is escaped
  // there and only the renderer's own tags are sent. It is parsed in a document of its own,
  // where nothing runs or loads. A link opens in a new tab, so it never replaces this page.
  const bodyOf = (m) => {
    const parsed = new DOMParser().parseFromString(m.html, 'text/html');
    for (const a of parsed.querySelectorAll('a')) a.target = '_blank';
    return el('div', { class: 'body' }, ...parsed.body.childNodes);
  };

  const message = (m) => {
    const node = el('div', { class: 'msg' + (m.mine ? ' mine' : '') });
    node.dataset.msgId = m.id;
    const bubble = el('div', { class: 'bubble' }, bodyOf(m));
    if (m.attachments.length) {
      // Each name opens the file rendered in its own tab, chosen by its position.
      const files = el('div', { class: 'meta attachments' }, 'attachments: ');
      m.attachments.forEach((name, i) => {
        if (i) files.append(', ');
        const href = '/attachment/' + encodeURIComponent(m.id) + '/' + i;
        files.append(el('a', { href, target: '_blank', rel: 'noopener' }, name));
      });
      bubble.append(files);
    }
    node.append(bubble);
    // The kind is shown only when it is not plain text.
    const meta = el('div', { class: 'meta' }, m.from + ' · ' + shortTime(m.time));
    if (m.kind !== 'text') meta.append(' · ', el('span', { class: 'kind' }, m.kind));
    node.append(meta);
    return node;
  };

  // Cmd+Enter (Ctrl+Enter elsewhere) in a text box does what clicking its button does.
  const bindSend = (field, button) => {
    field.addEventListener('keydown', (ev) => {
      if ((ev.metaKey || ev.ctrlKey) && ev.key === 'Enter') {
        ev.preventDefault();
        button.click();
      }
    });
  };

  // The Да/Нет countdown lives in state.pending, keyed by its task id, so a render or a
  // poll never restarts it; it ends by sending once or by a cancel that sends nothing.
  const stopCountdown = () => {
    if (state.pending) clearInterval(state.pending.timer);
    state.pending = null;
  };

  const cancelCountdown = () => {
    clearInterval(state.pending && state.pending.timer);
    state.pending = null;
    state.choice = '';
    render();
  };

  const sendAnswer = (taskId, body) => {
    if (!body || state.sending) return;
    state.sending = taskId;
    act('/api/reply', { msg_id: taskId, kind: 'result', body: body },
      () => { state.choice = ''; state.answerText = ''; draftDrop('answer:' + taskId); });
    render();
  };

  const tickCountdown = (pending) => {
    if (state.pending !== pending) { clearInterval(pending.timer); return; }
    pending.left -= 1;
    if (pending.left > 0) { render(); return; }
    stopCountdown();
    state.choice = '';
    sendAnswer(pending.taskId, pending.value);
  };

  const startCountdown = (taskId, value) => {
    if (state.pending || state.sending) return;
    const pending = { taskId: taskId, value: value, left: COUNTDOWN_SECONDS, timer: null };
    pending.timer = setInterval(() => tickCountdown(pending), 1000);
    state.pending = pending;
    render();
  };

  const answerBox = (view) => {
    if (view.open_task) {
      const taskId = view.open_task.id;
      if (state.pending && state.pending.taskId !== taskId) stopCountdown();
      const firstLook = state.choiceFor !== taskId;
      if (firstLook) state.answerText = draftGet('answer:' + taskId);
      // A choice belongs to the task it was made for: when a newer task becomes the open
      // one, the radios start empty, so one click never answers a task not yet read.
      if (state.choiceFor !== taskId) { state.choice = ''; state.choiceFor = taskId; }
      // A saved text answer reopens its box after a reload.
      if (firstLook && state.answerText) state.choice = 'text';
      const box = el('div', {});
      if (state.sending === taskId) {
        box.append(el('div', { class: 'meta' }, 'Отправка…'));
        return box;
      }
      const choices = el('div', { class: 'row' });
      // A task that offers lettered options is answered with its own letters; any other
      // task gets the yes/no pair. The free-text choice is always there.
      const offered = view.open_task.options || [];
      const quick = offered.length ? offered.map((o) => ['(' + o + ')', o])
        : [['Да', 'да'], ['Нет', 'нет']];
      for (const [label, value] of [...quick, ['Текст', 'text']]) {
        const radio = el('input', { type: 'radio', name: 'answer-' + taskId, value: value });
        radio.checked = state.choice === value;
        radio.disabled = !!state.pending;
        radio.addEventListener('change', () => {
          state.choice = value;
          state.choiceFor = taskId;
          if (value === 'text') {
            render();
            const field = document.getElementById('answer-area');
            if (field) field.focus();
          } else {
            startCountdown(taskId, value);
          }
        });
        choices.append(el('label', {}, radio, label));
      }
      // Closes the question at once, with no countdown: a result that says nothing was decided.
      const close = el('button', {}, 'Закрыть вопрос');
      close.disabled = !!state.pending;
      close.addEventListener('click', () => sendAnswer(taskId, CLOSE_BODY));
      choices.append(close);
      box.append(choices);
      if (state.pending) {
        const cancel = el('button', {}, 'Отменить');
        cancel.addEventListener('click', cancelCountdown);
        box.append(el('div', { class: 'row' },
          el('span', { class: 'meta' }, 'Отправка через ' + state.pending.left + '…'), cancel));
      } else if (state.choice === 'text') {
        const field = el('textarea', {
          placeholder: 'Ответ для ' + view.counterpart, id: 'answer-area', rows: 3,
        });
        field.value = state.answerText;
        const submit = el('button', {}, 'Отправить');
        submit.disabled = !state.answerText.trim();
        field.addEventListener('input', () => {
          state.answerText = field.value;
          draftPut('answer:' + taskId, field.value);
          submit.disabled = !field.value.trim();
        });
        submit.addEventListener('click', () => {
          voiceSettle(field);
          sendAnswer(taskId, field.value.trim());
        });
        bindSend(field, submit);
        const mic = micOf(field, () => ({ thread: view.thread }));
        box.append(el('div', { class: 'row' }, field),
          el('div', { class: 'row' }, submit, ...(mic ? [mic] : [])));
      }
      return box;
    }
    if (view.answered_task) {
      return el('div', { class: 'meta' }, 'Вы ответили: ' + view.answered_task.answer);
    }
    return null;
  };

  // The reply area is rebuilt only when this key changes (another thread, another open
  // task, an answered state, another say target) or when an action forces it, so a poll
  // tick never replaces a text field that may hold the caret.
  const replyKeyOf = (view) => {
    const answer = view.open_task ? 'open:' + view.open_task.id
      : view.answered_task ? 'done:' + view.answered_task.id + ':' + view.answered_task.answer
      : 'none';
    const target = view.open_task ? '' : view.say.mode + ':' + (view.say.hint || '');
    return view.thread + '|' + answer + '|' + target;
  };

  const updateReply = (view, force) => {
    const key = replyKeyOf(view);
    if (!force && key === state.replyKey) return;
    state.replyKey = key;
    voiceStopIn(replyBox);
    replyBox.replaceChildren();
    const box = answerBox(view);
    if (box) replyBox.append(box);
    // One control per state: while a task is open its answer control is the only input;
    // the thread's own box returns once the task is answered.
    if (!view.open_task) {
      if (view.say.mode === 'new') replyBox.append(el('div', { class: 'meta' }, view.say.hint));
      const area = el('textarea', {
        placeholder: 'Сообщение для ' + view.counterpart, id: 'say-area', rows: 3,
      });
      area.value = state.say;
      area.addEventListener('input', () => {
        state.say = area.value;
        draftPut('draft:' + view.thread, area.value);
      });
      const send = el('button', {}, 'Отправить');
      send.addEventListener('click', () => {
        voiceSettle(area);
        act(
          '/api/say', { thread: view.thread, body: area.value },
          () => { state.say = ''; draftDrop('draft:' + view.thread); },
        );
      });
      bindSend(area, send);
      const mic = micOf(area, () => ({ thread: view.thread }));
      replyBox.append(el('div', { class: 'row' }, area),
        el('div', { class: 'row' }, send, ...(mic ? [mic] : [])));
    }
  };

  const updateHead = (view) => {
    const row = ((state.data && state.data.threads) || [])
      .find((t) => t.thread === state.selected);
    headTitle.textContent = (row && row.title) || '(без текста)';
    headSub.textContent = 'Ветка: ' + view.counterpart;
  };

  // The message list is replaced only when its messages changed; the scroll position
  // stays unless the owner was at the bottom or the thread is a different one.
  const updateMsgs = (view) => {
    const sig = view.messages.map((m) => m.id).join(',');
    if (sig === state.msgsSig && view.thread === state.msgsThread) return;
    const sameThread = view.thread === state.msgsThread;
    const top = msgsBox.scrollTop;
    const nearBottom = msgsBox.scrollHeight - msgsBox.scrollTop - msgsBox.clientHeight < 24;
    msgsBox.replaceChildren();
    for (const m of view.messages) msgsBox.append(message(m));
    msgsBox.scrollTop = (nearBottom || !sameThread) ? msgsBox.scrollHeight : top;
    state.msgsSig = sig;
    state.msgsThread = view.thread;
  };

  const updateDetail = (force) => {
    const view = state.view;
    if (!view) {
      voiceStopIn(detailPane);
      if (detailPane.firstChild !== detailEmpty) detailPane.replaceChildren(detailEmpty);
      state.shownThread = null;
      return;
    }
    if (state.shownThread !== state.selected) {
      voiceStopIn(detailPane);
      detailPane.replaceChildren(headBox, msgsBox, replyBox);
      state.shownThread = state.selected;
      state.replyKey = '';
    }
    updateHead(view);
    updateMsgs(view);
    updateReply(view, force);
  };

  const showError = () => { errorBox.textContent = state.error; };

  // The recipient list is rebuilt only when it changes; the choice survives a poll, is
  // remembered in localStorage, and falls back to the server's default when it is gone.
  const updateRecipients = (data) => {
    const names = Array.isArray(data.peers) ? data.peers : [];
    const key = names.join('\\n');
    if (key !== state.peersKey) {
      state.peersKey = key;
      composeSelect.replaceChildren(...names.map((n) => el('option', { value: n }, n)));
    }
    if (!state.newTo) {
      try { state.newTo = localStorage.getItem(toKey()) || ''; } catch (e) { state.newTo = ''; }
    }
    const fallback = names.includes(data.peer) ? data.peer : names[0];
    if (!names.includes(state.newTo)) state.newTo = fallback || '';
    composeSelect.value = state.newTo;
    const none = names.length === 0;
    composeSelect.disabled = none;
    composeSend.disabled = none;
    composeArea.disabled = none;
    composeHint.textContent = none ? 'на шине нет других агентов' : '';
    composeArea.placeholder = none ? 'Новое сообщение' : 'Новое сообщение для ' + state.newTo;
  };

  const updateChrome = () => {
    const data = state.data;
    title.textContent = data ? 'agent-bus: ' + data.me : 'agent-bus';
    showError();
    panes.style.display = data ? '' : 'none';
    if (!data) return;
    updateRecipients(data);
    const backend = data.backend;
    const key = backend ? backend.mode + ':' + (backend.hub || '') : '';
    if (key === state.backendKey) return;
    state.backendKey = key;
    backendBox.replaceChildren();
    if (!backend) return;
    if (backend.mode === 'hub') {
      backendBox.append(el('div', { class: 'hub' }, 'hub: ' + backend.hub));
    } else {
      backendBox.append(el('div', { class: 'banner-local' },
        "LOCAL bus — not connected to a hub. Messages stay on this machine. "
          + "Set AGENT_BUS_HUB (or the plugin's hub_url) and restart."));
    }
  };

  const updateList = () => {
    const data = state.data;
    if (!data) return;
    const count = (statuses) => data.threads
      .filter((t) => !statuses || statuses.includes(t.status)).length;
    for (const [key, label, statuses] of FILTERS) {
      const button = filterButtons[key];
      button.textContent = label + ' ' + count(statuses);
      button.className = state.filter === key ? 'active' : '';
    }
    const shown = visibleStatuses();
    const rows = data.threads.filter((t) => !shown || shown.includes(t.status));
    threadsBox.replaceChildren();
    if (!rows.length) threadsBox.append(el('div', { class: 'meta' }, 'Нет веток.'));
    for (const t of rows) threadsBox.append(threadRow(t));
  };

  // Search replaces the thread list while the box holds a query of at least two
  // characters; a response that is not for the latest query is dropped.
  const SEARCH_MIN = 2;
  let searchTimer = null;
  let searchSeq = 0;

  const marked = (parts) => {
    const node = el('div', { class: 'snippet' }, parts[0]);
    if (parts[1]) node.append(el('mark', {}, parts[1]));
    node.append(parts[2]);
    return node;
  };

  const flashMessage = (id) => {
    for (const node of msgsBox.children) {
      if (node.dataset.msgId !== id) continue;
      node.scrollIntoView({ block: 'center' });
      node.classList.add('flash');
      setTimeout(() => node.classList.remove('flash'), 1800);
      return;
    }
  };

  const openHit = async (hit) => {
    await openThread(hit.thread);
    if (state.selected === hit.thread) flashMessage(hit.id);
  };

  const hitRow = (hit) => {
    const node = el('div', { class: 'hit' });
    node.append(el('div', { class: 'title' }, hit.title || '(без текста)'));
    const meta = el('div', { class: 'meta' },
      hit.from + ' → ' + hit.to + ' · ' + shortTime(hit.time));
    if (hit.kind !== 'text') meta.append(' · ', el('span', { class: 'kind' }, hit.kind));
    node.append(meta, marked(hit.parts));
    node.addEventListener('click', () => openHit(hit));
    return node;
  };

  const showSearch = (active) => {
    filterBar.style.display = active ? 'none' : '';
    threadsBox.style.display = active ? 'none' : '';
    searchBox.style.display = active ? '' : 'none';
  };

  const runSearch = async () => {
    const query = searchInput.value.trim();
    const seq = ++searchSeq;
    if (!query) { showSearch(false); return; }
    showSearch(true);
    if (query.length < SEARCH_MIN) {
      searchBox.replaceChildren(el('div', { class: 'meta' }, 'Введите минимум 2 символа.'));
      return;
    }
    let result;
    try {
      result = await call('/api/search?q=' + encodeURIComponent(query));
    } catch (e) {
      if (seq !== searchSeq) return;
      searchBox.replaceChildren(el('div', { class: 'error' }, String(e.message || e)));
      return;
    }
    if (seq !== searchSeq) return;
    searchBox.replaceChildren();
    if (!result.matches.length) searchBox.append(el('div', { class: 'meta' }, 'ничего не найдено'));
    for (const hit of result.matches) searchBox.append(hitRow(hit));
    if (result.truncated) {
      searchBox.append(el('div', { class: 'meta' },
        'Показаны первые ' + result.matches.length + ' совпадений, уточните запрос.'));
    }
  };

  const clearSearch = () => {
    searchInput.value = '';
    clearTimeout(searchTimer);
    runSearch();
  };

  // An explicit action: bring every part up to date, the reply area included.
  const render = () => {
    updateChrome();
    updateList();
    updateDetail(true);
  };

  // The page skeleton is built once; later updates change only text and the children of
  // #threads, #msgs and the reply area, so the compose box is never replaced.
  const title = el('h1', {}, 'agent-bus');
  const backendBox = el('div', {});
  const errorBox = el('div', { class: 'error', id: 'error' }, '');

  const toKey = () => {
    const b = state.data && state.data.backend;
    return 'compose-to:' + ((b && b.hub) || 'local') + ':' + (state.data ? state.data.me : '');
  };
  const composeSelect = el('select', { id: 'new-to', title: 'Кому' });
  composeSelect.addEventListener('change', () => {
    state.newTo = composeSelect.value;
    try { localStorage.setItem(toKey(), composeSelect.value); } catch (e) { /* not remembered */ }
    composeArea.placeholder = 'Новое сообщение для ' + composeSelect.value;
  });
  const composeLabel = el('div', { class: 'meta compose-label' }, 'Написать ', composeSelect);
  const composeHint = el('div', { class: 'meta' }, '');
  const composeArea = el('textarea', { placeholder: 'Новое сообщение', id: 'new-area' });
  composeArea.value = state.newBody;
  composeArea.addEventListener('input', () => {
    state.newBody = composeArea.value;
    draftPut('compose', composeArea.value);
  });
  const composeSend = el('button', {}, 'Отправить');
  composeSend.addEventListener('click', () => {
    if (!state.newTo) return;
    voiceSettle(composeArea);
    act(
      '/api/send', { body: composeArea.value, to: state.newTo },
      () => { state.newBody = ''; composeArea.value = ''; draftDrop('compose'); },
    );
  });
  bindSend(composeArea, composeSend);
  const composeMic = micOf(composeArea, () => ({ to: state.newTo }));
  const composeCard = el('div', { class: 'card' },
    composeLabel, composeHint, composeArea,
    el('div', { class: 'row' }, composeSend, ...(composeMic ? [composeMic] : [])));

  const filterButtons = {};
  const filterBar = el('div', { class: 'filters' });
  for (const [key, label] of FILTERS) {
    const button = el('button', { type: 'button' }, label);
    button.addEventListener('click', () => setFilter(key));
    filterButtons[key] = button;
    filterBar.append(button);
  }
  const threadsBox = el('div', { id: 'threads' });
  const searchInput = el('input', {
    type: 'search', class: 'search', id: 'search', placeholder: 'Поиск по сообщениям',
    maxLength: 200, autocomplete: 'off',
  });
  const searchBox = el('div', { id: 'results' });
  searchBox.style.display = 'none';
  searchInput.addEventListener('input', () => {
    clearTimeout(searchTimer);
    searchTimer = setTimeout(runSearch, 250);
  });
  searchInput.addEventListener('keydown', (ev) => {
    if (ev.key === 'Escape') { ev.preventDefault(); clearSearch(); }
  });
  const listPane = el('div', { class: 'list' },
    el('div', { class: 'listhead' }, searchInput, filterBar), searchBox, threadsBox, composeCard);

  const detailEmpty = el('div', { class: 'detail-empty' }, 'Выберите ветку слева.');
  const headTitle = el('div', { class: 'detail-title' }, '');
  const headSub = el('div', { class: 'meta' }, '');
  const headBox = el('div', { class: 'detail-head' }, headTitle, headSub);
  const msgsBox = el('div', { class: 'msgs', id: 'msgs' });
  const replyBox = el('div', { class: 'reply' });
  const detailPane = el('div', { class: 'detail', id: 'detail' }, detailEmpty);
  const panes = el('div', { class: 'panes' }, listPane, detailPane);
  panes.style.display = 'none';
  root.append(title, backendBox, errorBox, panes);

  load();
  setInterval(poll, 10000);
})();
"""
