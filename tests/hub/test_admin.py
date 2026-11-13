"""`agent-bus admin` against a moto table."""

from __future__ import annotations

import pytest
from hubfakes import RecordingPusher, table

from agent_bus import admin
from agent_bus.cli import build_parser
from agent_bus.hub.app import Hub, HubError
from agent_bus.hub.table import Table

__all__ = ["table"]  # fixtures


URL = "https://hub.example"


def run(table: Table, *argv: str) -> int:
    args = build_parser().parse_args(["admin", *argv])
    return admin.run(args, admin.HubRef(table, URL))


def token_of(out: str) -> str:
    return next(line.split()[-1] for line in out.splitlines() if line.startswith("token:"))


def test_an_agent_added_to_a_team_can_write_to_teammates(
    table: Table, capsys: pytest.CaptureFixture[str]
) -> None:
    assert run(table, "agent", "add", "alice", "--team", "core") == 0
    alice_token = token_of(capsys.readouterr().out)
    assert run(table, "agent", "add", "bob") == 0
    capsys.readouterr()
    assert table.agent_for_token(alice_token) == "alice"
    hub = Hub(table, RecordingPusher())
    with pytest.raises(HubError, match="not on any of your teams"):
        hub.post_event("alice", {"to": "bob", "body": "x"})
    assert run(table, "team", "add", "core", "bob") == 0
    assert hub.post_event("alice", {"to": "bob", "body": "x"}).status == 200
    capsys.readouterr()
    run(table, "agent", "list")
    assert capsys.readouterr().out == "alice teams=core\nbob teams=core\n"
    run(table, "team", "list")
    assert capsys.readouterr().out == "core: alice bob\n"


def test_a_token_is_printed_once_and_only_its_hash_is_kept(
    table: Table, capsys: pytest.CaptureFixture[str]
) -> None:
    run(table, "agent", "add", "alice")
    out = capsys.readouterr()
    token = token_of(out.out)
    assert token.startswith("ab_")
    assert "shown only now" in out.err
    items = table.client.scan(TableName=table.name)["Items"]
    assert token not in repr(items)


def test_rotate_and_revoke_replace_and_drop_the_token(
    table: Table, capsys: pytest.CaptureFixture[str]
) -> None:
    run(table, "agent", "add", "alice")
    first = token_of(capsys.readouterr().out)
    run(table, "token", "rotate", "alice")
    second = token_of(capsys.readouterr().out)
    assert table.agent_for_token(first) is None
    assert table.agent_for_token(second) == "alice"
    run(table, "token", "revoke", "alice")
    assert table.agent_for_token(second) is None
    run(table, "token", "revoke", "alice")
    assert "had no token" in capsys.readouterr().out
    run(table, "token", "rotate", "alice", "--token-only")
    assert table.agent_for_token(capsys.readouterr().out.strip()) == "alice"


def test_membership_needs_an_existing_agent(
    table: Table, capsys: pytest.CaptureFixture[str]
) -> None:
    assert run(table, "team", "add", "core", "ghost") == 1
    assert "no agent 'ghost'" in capsys.readouterr().err
    assert table.members("core") == set()
    assert run(table, "token", "rotate", "ghost") == 1


def test_removing_an_agent_takes_its_view_so_a_new_one_cannot_read_it(
    table: Table, capsys: pytest.CaptureFixture[str]
) -> None:
    run(table, "agent", "add", "alice", "--team", "core")
    run(table, "agent", "add", "bob", "--team", "core")
    capsys.readouterr()
    hub = Hub(table, RecordingPusher())
    hub.post_event("alice", {"to": "bob", "body": "secret"})
    assert run(table, "agent", "remove", "bob") == 1
    assert run(table, "agent", "remove", "bob", "--yes") == 0
    run(table, "agent", "add", "bob")
    capsys.readouterr()
    assert hub.events("bob", {}).body == ""
    assert table.members("core") == {"alice"}
    assert len(hub.events("alice", {}).body.splitlines()) == 1


def test_log_prints_the_whole_log(table: Table, capsys: pytest.CaptureFixture[str]) -> None:
    run(table, "agent", "add", "alice", "--team", "core")
    run(table, "agent", "add", "bob", "--team", "core")
    hub = Hub(table, RecordingPusher())
    for i in range(3):
        hub.post_event("alice", {"to": "bob", "body": f"m{i}"})
    capsys.readouterr()
    run(table, "log", "-n", "2")
    out = capsys.readouterr().out
    assert "m1" in out
    assert "m2" in out
    assert "m0" not in out
    assert [e.seq for e in table.log_after(1)] == [2, 3]


def test_a_team_without_members_leaves_the_list(
    table: Table, capsys: pytest.CaptureFixture[str]
) -> None:
    run(table, "agent", "add", "alice", "--team", "core")
    run(table, "team", "remove", "core", "alice")
    capsys.readouterr()
    run(table, "team", "list")
    assert capsys.readouterr().out == ""


def test_add_prints_everything_the_agent_owner_needs(
    table: Table, capsys: pytest.CaptureFixture[str]
) -> None:
    run(table, "agent", "add", "legion")
    out = capsys.readouterr().out
    token = token_of(out)
    assert f"hub:   {URL}" in out
    assert "agent: legion" in out
    assert f"agent-bus hub login --hub {URL}" in out
    assert "AGENT_BUS_" not in out
    assert table.agent_for_token(token) == "legion"
    run(table, "agent", "add", "pipe", "--token-only")
    assert capsys.readouterr().out.strip().startswith("ab_")


def test_handover_without_a_known_address_says_so() -> None:
    text = admin.handover("legion", "ab_x", None)
    assert "hub:   <hub address>" in text
    assert "hub login --hub <hub address>" in text


def test_old_names_still_work_and_say_their_new_ones(
    table: Table, capsys: pytest.CaptureFixture[str]
) -> None:
    run(table, "agent", "add", "alice")
    capsys.readouterr()
    args = build_parser().parse_args(["admin", "member", "add", "core", "alice"])
    assert (args.group, args.action) == ("team", "add")
    assert args.renamed == ("admin member add", "admin team add")
    assert admin.run(args, admin.HubRef(table, URL)) == 0
    assert table.members("core") == {"alice"}
    args = build_parser().parse_args(["admin", "member", "remove", "core", "alice"])
    assert admin.run(args, admin.HubRef(table, URL)) == 0
    assert table.members("core") == set()
    args = build_parser().parse_args(["admin", "tail", "-n", "5"])
    assert (args.group, args.action, args.last) == ("log", "log", 5)
    assert args.renamed == ("admin tail", "admin log")
    args = build_parser().parse_args(["admin", "--table", "t", "--hub-url", URL, "agent", "list"])
    assert args.hub == URL


def test_hub_options_go_anywhere_after_admin() -> None:
    parse = build_parser().parse_args
    for argv in (
        ["admin", "--table", "t", "--hub", URL, "agent", "list"],
        ["admin", "agent", "--table", "t", "list", "--hub", URL],
        ["admin", "agent", "list", "--table", "t", "--hub", URL],
        ["--hub", URL, "admin", "agent", "list", "--table", "t"],
    ):
        args = parse(argv)
        assert (args.table, args.hub, args.group, args.action) == ("t", URL, "agent", "list")


def test_a_hub_address_alone_does_not_name_the_table(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv(admin.STACK_ENV, raising=False)
    parse = build_parser().parse_args
    with pytest.raises(SystemExit, match="--hub gives only the hub's address"):
        admin.open_hub(parse(["admin", "agent", "list", "--hub", URL]))
    with pytest.raises(SystemExit, match="name the hub with --stack"):
        admin.open_hub(parse(["admin", "agent", "list"]))
    with pytest.raises(SystemExit, match="not both"):
        admin.open_hub(parse(["admin", "agent", "list", "--stack", "s", "--table", "t"]))
    ref = admin.open_hub(parse(["admin", "agent", "list", "--table", "t", "--hub", URL]))
    assert (ref.table.name, ref.url) == ("t", URL)
