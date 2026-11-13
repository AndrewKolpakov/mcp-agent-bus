"""`agent-bus admin`: agents, tokens and teams on a hub, run by its owner.

It writes the hub's table directly with the caller's AWS credentials, so
the hub's API has no admin routes to protect. A token is printed once, when
it is made, together with everything else the agent's owner needs: the
hub's address, the agent's name and the command that stores the token on
their machine. The table keeps only the token's hash.
"""

from __future__ import annotations

import argparse
import os
import sys
import time
from dataclasses import dataclass
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from agent_bus.hub.table import Table

STACK_ENV = "AGENT_BUS_ADMIN_STACK"
FOLLOW_SECONDS = 2.0
DEFAULT_LOG = 20
INSTALL_FROM = "git+https://github.com/AndrewKolpakov/mcp-agent-bus"


@dataclass(frozen=True)
class HubRef:
    table: Table
    url: str | None
    """The hub's HTTP address; known from a stack, or from --hub with --table."""


def _hub_options() -> argparse.ArgumentParser:
    """--stack, --table and --hub, accepted anywhere after `admin`.

    Defaults are suppressed so a flag given before the group is not reset
    by the parser of the action after it.
    """
    options = argparse.ArgumentParser(add_help=False)
    group = options.add_argument_group("hub")
    group.add_argument(
        "--stack", default=argparse.SUPPRESS, help=f"hub stack name (default: ${STACK_ENV})"
    )
    group.add_argument(
        "--table", default=argparse.SUPPRESS, help="hub table name, instead of a stack"
    )
    group.add_argument(
        "--hub",
        metavar="URL",
        default=argparse.SUPPRESS,
        help="the hub's https address, for the handover block; the stack knows it",
    )
    group.add_argument("--hub-url", dest="hub", default=argparse.SUPPRESS, help=argparse.SUPPRESS)
    return options


def add_parser(
    sub: argparse._SubParsersAction[argparse.ArgumentParser], help: str
) -> argparse.ArgumentParser:
    hub = _hub_options()

    def leaf(
        parent: argparse._SubParsersAction[argparse.ArgumentParser], name: str, text: str | None
    ) -> argparse.ArgumentParser:
        if text is None:
            return parent.add_parser(name, parents=[hub])
        return parent.add_parser(name, parents=[hub], help=text, description=text)

    admin = sub.add_parser("admin", parents=[hub], help=help, description=help)
    groups = admin.add_subparsers(dest="group", metavar="<group>", required=True)

    agent = groups.add_parser("agent", parents=[hub], help="agents").add_subparsers(
        dest="action", metavar="<action>", required=True
    )
    add = leaf(agent, "add", "register an agent and print its token")
    add.add_argument("name")
    add.add_argument("--team", action="append", default=[], help="also add it to this team")
    add.add_argument("--token-only", action="store_true", help="print just the token, for a pipe")
    leaf(agent, "list", "agents and their teams")
    remove = leaf(agent, "remove", "delete an agent, its token, teams and view")
    remove.add_argument("name")
    remove.add_argument("--yes", action="store_true", help="confirm; the view cannot be restored")

    token = groups.add_parser("token", parents=[hub], help="tokens").add_subparsers(
        dest="action", metavar="<action>", required=True
    )
    rotate = leaf(token, "rotate", "issue a new token; the old one stops working")
    rotate.add_argument("name")
    rotate.add_argument("--token-only", action="store_true", help="print just the token")
    leaf(token, "revoke", "leave the agent without a token").add_argument("name")

    team = groups.add_parser("team", parents=[hub], help="teams and their members").add_subparsers(
        dest="action", metavar="<action>", required=True
    )
    leaf(team, "list", "teams and their members")
    for action, text in (("add", "add agents to a team"), ("remove", "take agents off a team")):
        parser = leaf(team, action, text)
        parser.add_argument("team")
        parser.add_argument("agents", nargs="+", metavar="agent")

    log = leaf(groups, "log", "the hub's whole log, every agent's events")
    _log_options(log)
    log.set_defaults(action="log")

    # Old names, kept working and out of the help: `member add|remove` is now
    # `team add|remove`, `tail` is now `log`.
    member = groups.add_parser("member", parents=[hub]).add_subparsers(
        dest="action", metavar="<action>", required=True
    )
    for action in ("add", "remove"):
        parser = leaf(member, action, None)
        parser.add_argument("team")
        parser.add_argument("agents", nargs="+", metavar="agent")
        parser.set_defaults(
            group="team", renamed=(f"admin member {action}", f"admin team {action}")
        )
    tail = leaf(groups, "tail", None)
    _log_options(tail)
    tail.set_defaults(group="log", action="log", renamed=("admin tail", "admin log"))
    return admin


def _log_options(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "-n", "--last", type=int, default=DEFAULT_LOG, help="newest N (default %(default)s)"
    )
    parser.add_argument("-f", "--follow", action="store_true", help="keep printing new events")
    parser.add_argument("--json", action="store_true", help="raw log lines")


def open_hub(args: argparse.Namespace) -> HubRef:
    import boto3

    from agent_bus.hub.table import Table

    table = getattr(args, "table", None)
    stack = getattr(args, "stack", None)
    url = getattr(args, "hub", None)
    if table and stack:
        raise SystemExit("agent-bus admin: pass --stack or --table, not both")
    if table:
        return HubRef(Table(table), url)
    stack = stack or os.environ.get(STACK_ENV)
    if not stack:
        if url:
            raise SystemExit(
                "agent-bus admin: --hub gives only the hub's address; name its stack with"
                f" --stack or ${STACK_ENV}, or its table with --table"
            )
        raise SystemExit(f"agent-bus admin: name the hub with --stack, --table or ${STACK_ENV}")
    found = boto3.client("cloudformation").describe_stacks(StackName=stack)["Stacks"][0]
    outputs = {o["OutputKey"]: o["OutputValue"] for o in found.get("Outputs", [])}
    return HubRef(Table(outputs["TableName"]), url or outputs.get("HttpUrl"))


def run(args: argparse.Namespace, hub: HubRef | None = None) -> int:
    try:
        from botocore.exceptions import BotoCoreError, ClientError
    except ImportError:
        raise SystemExit(
            "agent-bus admin needs boto3: run it from the repository with `uv run`,"
            " or install agent-bus[admin]"
        ) from None

    try:
        return _run(args, hub or open_hub(args))
    except (LookupError, ValueError, BotoCoreError, ClientError) as exc:
        print(f"agent-bus admin: {exc}", file=sys.stderr)
        return 1


def handover(name: str, token: str, url: str | None) -> str:
    """Everything the agent's owner needs, in one block to pass on privately."""
    hub = url or "<hub address>"
    lines = [
        f"hub:   {hub}",
        f"agent: {name}",
        f"token: {token}",
        "",
        "On the agent's machine, store the token (paste it, then Ctrl-D):",
        f"  uvx --from {INSTALL_FROM} agent-bus hub login --hub {hub}",
        f"Then set the plugin's hub_url to {hub} and agent_name to {name}.",
    ]
    return "\n".join(lines)


def _run(args: argparse.Namespace, hub: HubRef) -> int:
    from agent_bus.cli import _dump, format_event

    table = hub.table

    what = (args.group, args.action)
    if what == ("agent", "add"):
        token = table.create_agent(args.name)
        for team in args.team:
            table.add_member(team, args.name)
        print(token if args.token_only else handover(args.name, token, hub.url))
        print(f"agent {args.name} created; the token is shown only now", file=sys.stderr)
    elif what == ("agent", "list"):
        for name in table.agents():
            print(f"{name} teams={','.join(sorted(table.teams(name))) or '-'}")
    elif what == ("agent", "remove"):
        if not args.yes:
            print(
                f"agent-bus admin: removing {args.name} deletes its view; pass --yes",
                file=sys.stderr,
            )
            return 1
        table.remove_agent(args.name)
        print(f"removed {args.name}")
    elif what == ("token", "rotate"):
        token = table.rotate_token(args.name)
        print(token if args.token_only else handover(args.name, token, hub.url))
        print(
            f"new token for {args.name}, shown only now; the old one is refused now on"
            " WebSocket and within 60 s over HTTP",
            file=sys.stderr,
        )
    elif what == ("token", "revoke"):
        done = table.revoke_token(args.name)
        print(f"revoked the token of {args.name}" if done else f"{args.name} had no token")
    elif what == ("team", "list"):
        for team in table.all_teams():
            print(f"{team}: {' '.join(sorted(table.members(team))) or '-'}")
    elif what in (("team", "add"), ("team", "remove")):
        for agent in args.agents:
            if args.action == "add":
                table.add_member(args.team, agent)
            else:
                table.remove_member(args.team, agent)
        verb = "added to" if args.action == "add" else "removed from"
        print(f"{' '.join(args.agents)} {verb} {args.team}")
    elif what == ("log", "log"):
        events = table.log_tail(args.last)
        for event in events:
            print(_dump(event) if args.json else format_event(event), flush=True)
        last = (events[-1].seq or 0) if events else 0
        while args.follow:
            time.sleep(FOLLOW_SECONDS)
            for event in table.log_after(last):
                print(_dump(event) if args.json else format_event(event), flush=True)
                last = event.seq or last
    return 0
