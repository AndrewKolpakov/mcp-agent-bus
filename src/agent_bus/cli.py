"""Command-line entry point: `agent-bus <command>`.

The MCP server and every hook run through this one entry point, so the
plugin needs a single executable on the bus.
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import sys
import time
from collections.abc import Mapping, Sequence
from datetime import datetime
from pathlib import Path

from agent_bus import __version__, admin, config, hooks
from agent_bus.backend import open_backend
from agent_bus.bus import DEFAULT_HISTORY, Bus, BusError, Peer, parse_since
from agent_bus.models import KINDS, Event, MessageEvent, now
from agent_bus.names import PERMISSION_RULE, PLUGIN_ID
from agent_bus.store import EventStore


def _session_options() -> argparse.ArgumentParser:
    """--as, --hub and --bus-dir, accepted before or after the command.

    Defaults are suppressed so a flag given before the command is not reset
    by the command's own parser; main() reads them with getattr.
    """
    options = argparse.ArgumentParser(add_help=False)
    group = options.add_argument_group("agent and bus")
    group.add_argument(
        "--as",
        dest="agent",
        default=argparse.SUPPRESS,
        help="act as this agent (default: $AGENT_BUS_AS, then $AGENT_BUS_NAME)",
    )
    group.add_argument(
        "--hub",
        metavar="URL",
        default=argparse.SUPPRESS,
        help="the hub's https address (default: $AGENT_BUS_VIA, then $AGENT_BUS_HUB);"
        " without one the bus is the local directory",
    )
    group.add_argument(
        "--bus-dir",
        metavar="DIR",
        default=argparse.SUPPRESS,
        help="bus directory (default: $AGENT_BUS_DIR or ~/.agent-bus)",
    )
    return options


class _Commands:
    """Subcommands registered under a help section; unlisted ones stay hidden."""

    def __init__(
        self,
        sub: argparse._SubParsersAction[argparse.ArgumentParser],
        session: argparse.ArgumentParser,
    ) -> None:
        self.sub = sub
        self.session = session
        self.sections: dict[str, list[tuple[str, str]]] = {}

    def note(self, section: str, name: str, text: str) -> None:
        self.sections.setdefault(section, []).append((name, text))

    def add(
        self, section: str | None, name: str, text: str, **kwargs: object
    ) -> argparse.ArgumentParser:
        if section is not None:
            self.note(section, name, text)
        kwargs.setdefault("description", text)
        return self.sub.add_parser(name, parents=[self.session], **kwargs)  # type: ignore[arg-type]

    def hidden(self, name: str, **kwargs: object) -> argparse.ArgumentParser:
        return self.sub.add_parser(name, **kwargs)  # type: ignore[arg-type]

    def epilog(self) -> str:
        width = max(len(name) for rows in self.sections.values() for name, _ in rows) + 2
        blocks = [
            f"{title}:\n" + "\n".join(f"  {name:<{width}}{text}" for name, text in rows)
            for title, rows in self.sections.items()
        ]
        blocks.append(
            "--as, --hub and --bus-dir go before or after the command.\n"
            "Run agent-bus <command> --help for a command's options."
        )
        return "\n\n".join(blocks)


def _log_options(parser: argparse.ArgumentParser, *, last: int | None) -> None:
    parser.add_argument(
        "-n", "--last", type=int, default=last, help="newest N (default %(default)s)"
    )
    parser.add_argument("--all", action="store_true", help="the whole log, no cap")
    parser.add_argument("-f", "--follow", action="store_true", help="keep printing new events")
    parser.add_argument("--json", action="store_true", help="raw log lines")


def build_parser() -> argparse.ArgumentParser:
    session = _session_options()
    parser = argparse.ArgumentParser(
        prog="agent-bus",
        usage="agent-bus [--as AGENT] [--hub URL] [--bus-dir DIR] <command> ...",
        description="Message bus between Claude Code and Codex sessions,\n"
        "on one machine or across machines through a hub.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        parents=[session],
    )
    parser.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    sub = parser.add_subparsers(
        dest="command", metavar="<command>", prog="agent-bus", help=argparse.SUPPRESS
    )
    commands = _Commands(sub, session)

    messages = "Messages"
    send = commands.add(messages, "send", "send a message to another agent")
    send.add_argument("--to", required=True, help="recipient agent name")
    send.add_argument("--kind", choices=KINDS, default="text")
    send.add_argument("--reply-to", help="id of the message this answers")
    send.add_argument("--thread", help="post into this thread without replying to a message")
    send.add_argument(
        "-a", "--attach", action="append", default=[], metavar="PATH", help="attach a file"
    )
    send.add_argument("body", help="message text, or '-' to read it from stdin")

    inbox = commands.add(messages, "inbox", "list messages addressed to you")
    inbox.add_argument("--all", action="store_true", help="include acknowledged messages")
    inbox.add_argument("--json", action="store_true", help="one JSON event per line")

    history = commands.add(messages, "history", "messages you sent and received, filtered")
    history.add_argument("--from", dest="sender", help="only messages from this agent")
    history.add_argument("--thread", help="only this thread")
    history.add_argument("--since", help="ISO-8601 time or an age: 30m, 2h, 1d")
    history.add_argument(
        "-n", "--last", type=int, default=DEFAULT_HISTORY, help="newest N (default %(default)s)"
    )
    history.add_argument("--all", action="store_true", help="every match, no cap")
    history.add_argument("--json", action="store_true", help="one JSON event per line")

    ack = commands.add(messages, "ack", "mark messages as handled")
    ack.add_argument("ids", nargs="+", metavar="id")

    fetch = commands.add(messages, "attachments", "fetch a message's files, checked by sha256")
    fetch.add_argument("msg_id")

    peers = commands.add(messages, "peers", "other agents: live or not, busy with what")
    peers.add_argument("--json", action="store_true")

    _log_options(
        commands.add(messages, "log", "the bus's event log, every event you can see"),
        last=DEFAULT_HISTORY,
    )

    sessions = "Sessions"
    claude = commands.add(
        sessions,
        "claude",
        "start a Claude Code session on the bus",
        description="Start Claude Code on the bus with the channel loaded, keeping the "
        "current environment (CLAUDE_CONFIG_DIR and the rest). --as and --hub pick the "
        "agent and the hub for this session over the plugin's settings. "
        "Arguments after -- go to claude.",
    )
    claude.add_argument("claude_args", nargs="*", metavar="-- ARGS", help="arguments for claude")

    codex = commands.add(
        sessions,
        "codex",
        "start a Codex session on the bus",
        description="Start Codex with this agent's bus server, for this session only. "
        "Arguments after -- go to codex.",
    )
    codex.add_argument("codex_args", nargs="*", metavar="-- ARGS", help="arguments for codex")

    web = commands.add(sessions, "web", "a local web page to read and answer your messages")
    web.add_argument("--port", type=int, default=8765, help="port on 127.0.0.1 (default 8765)")

    hub = commands.add(None, "hub", "this machine's connection to a hub")
    actions = hub.add_subparsers(dest="hub_action", metavar="<action>", required=True)
    for name, text in (
        ("login", "store a hub token read from stdin, once the hub accepts it"),
        ("status", "the hub and agent in use, and whether the token works"),
        ("sync", "bring the local mirror of the hub up to date"),
        ("list", "hubs and agents with a token on this machine"),
        ("logout", "delete this agent's token for the hub"),
    ):
        commands.note("Hub", f"hub {name}", text)
        actions.add_parser(name, parents=[session], help=text, description=text)

    admin_help = "manage a hub's agents, tokens and teams (AWS credentials)"
    admin.add_parser(sub, admin_help)
    commands.note("Hub administration", "admin", admin_help)

    # Started by Claude Code and Codex, not by hand.
    commands.hidden("serve")
    commands.hidden("hook").add_argument("event", choices=hooks.EVENTS)

    # Old names, kept working and out of the help.
    commands.hidden("hub-token", parents=[session]).set_defaults(
        command="hub", hub_action="login", renamed=("hub-token", "hub login")
    )
    commands.hidden("sync", parents=[session]).set_defaults(
        command="hub", hub_action="sync", renamed=("sync", "hub sync")
    )
    tail = commands.hidden("tail", parents=[session])
    _log_options(tail, last=None)
    tail.set_defaults(command="log", renamed=("tail", "log"))

    parser.epilog = commands.epilog()
    return parser


def format_event(event: Event) -> str:
    stamp = event.ts.astimezone().strftime("%H:%M:%S")
    if isinstance(event, MessageEvent):
        reply = f" re {event.reply_to}" if event.reply_to else ""
        body = event.body.replace("\n", "\n    ")
        files = "".join(
            f"\n    + {a.name} ({a.size} bytes, sha256 {a.sha256})" for a in event.attachments or ()
        )
        head = f"{stamp} {event.sender} -> {event.to} [{event.kind}] {event.id}{reply}"
        return f"{head}\n    {body}{files}"
    if event.type == "human_turn":
        return f"{stamp} human turn for {event.agent}"
    if event.type == "session_ready":
        return f"{stamp} session ready for {event.agent}"
    if event.type == "delivered":
        return f"{stamp} delivered {event.id} to {event.to}"
    return f"{stamp} ack {event.id} by {event.by}"


def _ago(stamp: datetime, at: datetime) -> str:
    seconds = max(0, int((at - stamp).total_seconds()))
    if seconds < 60:
        return f"{seconds}s"
    minutes = seconds // 60
    if minutes < 60:
        return f"{minutes}m"
    hours, minutes = divmod(minutes, 60)
    if hours < 48:
        return f"{hours}h{minutes:02d}m"
    return f"{hours // 24}d"


def _clock(stamp: datetime) -> str:
    return stamp.astimezone().strftime("%H:%M" if stamp.date() == now().date() else "%m-%d %H:%M")


def format_peer(peer: Peer, at: datetime | None = None) -> str:
    """`bob  working 25m (since 09:58)  last sent 3m ago  unread by them 1`, then tasks."""
    at = at or now()
    status = peer.status
    line = f"{peer.name}  {status.state.replace('_', ' ')}"
    if status.since is not None:
        line += f" {_ago(status.since, at)} (since {_clock(status.since)})"
    line += "  last sent " + (f"{_ago(status.last_sent, at)} ago" if status.last_sent else "never")
    if peer.unread_by_them:
        line += f"  unread by them {peer.unread_by_them}"
    for task in status.tasks:
        line += (
            f"\n    task thread={task.thread} msg_id={task.msg_id} from {task.sender}, "
            f"open {_ago(task.since, at)} (since {_clock(task.since)})"
        )
    return line


def _dump(event: Event) -> str:
    return event.model_dump_json(by_alias=True, exclude_none=True)


def _tail(store: EventStore, *, last: int | None, follow: bool, raw: bool) -> int:
    result = store.read_all()
    offset = result.offset
    events = result.events
    if last is not None:
        events = events[-last:] if last > 0 else []
    for event in events:
        print(_dump(event) if raw else format_event(event), flush=True)
    while follow:
        time.sleep(0.3)
        result = store.read_from(offset)
        offset = result.offset
        for event in result.events:
            print(_dump(event) if raw else format_event(event), flush=True)
    return 0


def session_env(environ: Mapping[str, str]) -> dict[str, str]:
    """The caller's environment for a session, without agent-bus's own venv.

    Run through scripts/run.sh or uvx, this process sees its venv in
    VIRTUAL_ENV, PATH and UV_PROJECT_ENVIRONMENT; left there, they would make
    `uv run` in the session's projects use agent-bus's venv.
    """
    env = dict(environ)
    venv = Path(sys.prefix).resolve()

    def ours(path: str, target: Path) -> bool:
        return bool(path) and Path(path).resolve() == target

    for key in ("VIRTUAL_ENV", "UV_PROJECT_ENVIRONMENT"):
        if ours(env.get(key, ""), venv):
            del env[key]
    if "PATH" in env:
        parts = env["PATH"].split(os.pathsep)
        env["PATH"] = os.pathsep.join(p for p in parts if not ours(p, venv / "bin"))
    return env


def claude_argv(claude_bin: str, extra: Sequence[str]) -> list[str]:
    rest = list(extra[1:] if extra[:1] == ["--"] else extra)
    return [
        claude_bin,
        "--allowedTools",
        PERMISSION_RULE,
        "--dangerously-load-development-channels",
        f"plugin:{PLUGIN_ID}",
        *rest,
    ]


def _claude(agent: str | None, hub: str | None, extra: Sequence[str]) -> int:
    """Exec claude on the bus; `agent` and `hub` are an explicit --as and --hub."""
    env = session_env(os.environ)
    claude_bin = shutil.which("claude", path=env.get("PATH"))
    if claude_bin is None:
        raise BusError("claude is not on PATH")
    env["AGENT_BUS_SESSION"] = "1"
    if agent:
        # AGENT_BUS_AS, not AGENT_BUS_NAME: the manifest's env block sets the
        # latter for the server from agent_name, over the shell's value.
        env["AGENT_BUS_AS"] = agent
    if hub:
        # AGENT_BUS_VIA, not AGENT_BUS_HUB, for the same reason with hub_url.
        env["AGENT_BUS_VIA"] = hub
    os.execve(claude_bin, claude_argv(claude_bin, extra), env)


CODEX_SERVER = "agent-bus"
CODEX_OPENING = (
    'You are on agent-bus as agent "{me}". Call its peers tool once, then tell me in one '
    "line who else is on the bus."
)


def codex_argv(cfg: config.Config, codex_bin: str, extra: Sequence[str]) -> list[str]:
    """The codex command line that puts this one session on the bus.

    The server is configured with -c for this session only, so plain `codex`,
    and `codex exec` runs started from a bus session, stay off the bus.
    """
    agent = cfg.require_agent()
    env = {
        "AGENT_BUS_SESSION": "1",
        "AGENT_BUS_CHANNEL": "codex",
        "AGENT_BUS_NAME": agent,
        "AGENT_BUS_DIR": str(cfg.bus_dir),
        "AGENT_BUS_CODEX_BIN": codex_bin,
    }
    if cfg.hub:
        env["AGENT_BUS_HUB"] = cfg.hub
    table = ", ".join(f"{key} = {json.dumps(value)}" for key, value in env.items())
    server = f"mcp_servers.{CODEX_SERVER}"
    overrides = {
        "command": json.dumps(sys.executable),
        "args": json.dumps(["-m", "agent_bus", "serve"]),
        "env": f"{{ {table} }}",
        "startup_timeout_sec": "60",
        "tool_timeout_sec": "330",
        "default_tools_approval_mode": '"approve"',
    }
    argv = [codex_bin, "--no-daemon"]
    for key, value in overrides.items():
        argv += ["-c", f"{server}.{key}={value}"]
    rest = list(extra[1:] if extra[:1] == ["--"] else extra)
    return [*argv, *rest, CODEX_OPENING.format(me=agent)]


def _codex(cfg: config.Config, extra: Sequence[str]) -> int:
    env = session_env(os.environ)
    codex_bin = shutil.which("codex", path=env.get("PATH"))
    if codex_bin is None:
        raise BusError("codex is not on PATH")
    os.execve(codex_bin, codex_argv(cfg, codex_bin, extra), env)


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.command is None:
        parser.print_help()
        return 2
    if args.command == "hook":
        # Before config.load: a hook handles its own configuration errors and
        # always exits 0, so a misconfigured bus never blocks a turn.
        return hooks.run(args.event)
    renamed = getattr(args, "renamed", None)
    if renamed:
        old, new = renamed
        print(
            f"agent-bus: '{old}' is now 'agent-bus {new}'; the old name still works",
            file=sys.stderr,
        )
    if args.command == "admin":
        # The hub's owner, not an agent: no agent name or bus config needed.
        return admin.run(args)
    agent_flag = getattr(args, "agent", None)
    hub_flag = getattr(args, "hub", None)
    dir_flag = getattr(args, "bus_dir", None)
    try:
        cfg = config.load(bus_dir=dir_flag, agent=agent_flag, hub=hub_flag)
        if args.command == "serve":
            # The server opens the backend itself and reports a broken hub
            # setup to the session instead of failing to start.
            import anyio

            from agent_bus.server import serve

            anyio.run(serve, cfg)
            return 0
        if args.command == "hub":
            from agent_bus import hub_commands

            action = args.hub_action
            if action == "login":
                return hub_commands.login(cfg, sys.stdin)
            if action == "status":
                return hub_commands.status(
                    cfg, agent_flag=agent_flag, hub_flag=hub_flag, dir_flag=dir_flag
                )
            if action == "sync":
                return hub_commands.sync(cfg)
            if action == "list":
                return hub_commands.list_tokens(cfg)
            return hub_commands.logout(cfg)
        if args.command == "web":
            from agent_bus import web

            return web.run(cfg, port=args.port)
        if args.command == "codex":
            return _codex(cfg, args.codex_args)
        if args.command == "claude":
            return _claude(agent_flag and cfg.agent, hub_flag and cfg.hub, args.claude_args)
        backend = open_backend(cfg)
        if args.command == "log":
            last = None if args.all else args.last
            return _tail(backend.store, last=last, follow=args.follow, raw=args.json)
        bus = Bus(
            backend.store,
            cfg.require_agent(),
            registry=backend.registry,
            rate_limit=cfg.rate_limit,
            rate_window=cfg.rate_window,
        )
        if args.command == "send":
            body = sys.stdin.read() if args.body == "-" else args.body
            message = bus.send(
                args.to,
                body,
                kind=args.kind,
                reply_to=args.reply_to,
                attachments=args.attach,
                thread=args.thread,
            )
            print(message.id)
        elif args.command == "inbox":
            for message in bus.inbox(unread_only=not args.all):
                print(_dump(message) if args.json else format_event(message))
        elif args.command == "history":
            found = bus.history(
                sender=args.sender,
                thread=args.thread,
                since=parse_since(args.since) if args.since else None,
                last=None if args.all else args.last,
            )
            for message in found:
                print(_dump(message) if args.json else format_event(message))
        elif args.command == "attachments":
            for attachment, path in bus.attachments(args.msg_id):
                print(f"{path}  {attachment.name}  {attachment.size} bytes  {attachment.sha256}")
        elif args.command == "ack":
            for msg_id in args.ids:
                print(f"{msg_id} {'acked' if bus.ack(msg_id) else 'already acked'}")
        elif args.command == "peers":
            for peer in bus.peers():
                print(json.dumps(peer.to_json()) if args.json else format_peer(peer))
        return 0
    except (BusError, ValueError) as exc:
        print(f"agent-bus: {exc}", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        return 130
