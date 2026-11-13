"""The single entry point every plugin component runs through."""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

from agent_bus import __version__
from agent_bus.cli import main


def test_version_flag_prints_the_package_version(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as exc:
        main(["--version"])
    assert exc.value.code == 0
    assert capsys.readouterr().out.strip() == f"agent-bus {__version__}"


def test_no_command_prints_help_and_signals_usage_error(capsys: pytest.CaptureFixture[str]) -> None:
    assert main([]) == 2
    assert "usage: agent-bus" in capsys.readouterr().out


def test_module_entry_point_runs_the_same_cli() -> None:
    result = subprocess.run(
        [sys.executable, "-m", "agent_bus", "--version"],
        capture_output=True,
        text=True,
        check=True,
    )
    assert result.stdout.strip() == f"agent-bus {__version__}"


def _run(bus_dir: Path, *argv: str) -> int:
    return main(["--bus-dir", str(bus_dir), *argv])


def test_send_inbox_ack_round_trip(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    assert _run(tmp_path, "--as", "alice", "send", "--to", "bob", "--kind", "task", "do it") == 0
    msg_id = capsys.readouterr().out.strip()
    assert len(msg_id) == 26

    assert _run(tmp_path, "--as", "bob", "inbox", "--json") == 0
    lines = capsys.readouterr().out.strip().splitlines()
    assert [json.loads(line)["id"] for line in lines] == [msg_id]

    assert _run(tmp_path, "--as", "bob", "ack", msg_id) == 0
    assert capsys.readouterr().out.strip() == f"{msg_id} acked"
    assert _run(tmp_path, "--as", "bob", "inbox") == 0
    assert capsys.readouterr().out == ""
    assert _run(tmp_path, "--as", "bob", "inbox", "--all") == 0
    assert "alice -> bob [task]" in capsys.readouterr().out


def test_send_reads_body_from_stdin(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(sys, "stdin", __import__("io").StringIO("from stdin\nline two"))
    assert _run(tmp_path, "--as", "alice", "send", "--to", "bob", "-") == 0
    capsys.readouterr()
    assert _run(tmp_path, "--as", "bob", "inbox", "--json") == 0
    assert json.loads(capsys.readouterr().out)["body"] == "from stdin\nline two"


def test_send_thread_posts_into_a_thread_after_a_result(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert _run(tmp_path, "--as", "alice", "send", "--to", "bob", "--kind", "task", "do it") == 0
    task_id = capsys.readouterr().out.strip()
    assert (
        _run(
            tmp_path,
            "--as",
            "bob",
            "send",
            "--to",
            "alice",
            "--kind",
            "result",
            "--reply-to",
            task_id,
            "done",
        )
        == 0
    )
    capsys.readouterr()

    assert (
        _run(
            tmp_path,
            "--as",
            "alice",
            "send",
            "--to",
            "bob",
            "--kind",
            "task",
            "--thread",
            task_id,
            "next",
        )
        == 0
    )
    new_id = capsys.readouterr().out.strip()
    assert _run(tmp_path, "--as", "alice", "history", "--thread", task_id, "--json") == 0
    rows = [json.loads(line) for line in capsys.readouterr().out.strip().splitlines()]
    assert [r["id"] for r in rows][-1] == new_id
    assert rows[-1]["thread"] == task_id
    assert "reply_to" not in rows[-1]


def test_send_thread_and_reply_to_together_fail(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert _run(tmp_path, "--as", "alice", "send", "--to", "bob", "hi") == 0
    first = capsys.readouterr().out.strip()
    code = _run(
        tmp_path,
        "--as",
        "alice",
        "send",
        "--to",
        "bob",
        "--reply-to",
        first,
        "--thread",
        first,
        "x",
    )
    assert code == 1
    assert "pass reply_to or thread, not both" in capsys.readouterr().err


def test_send_thread_unknown_thread_fails(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert _run(tmp_path, "--as", "alice", "send", "--to", "bob", "--thread", "NOPE", "x") == 1
    assert "unknown thread: NOPE" in capsys.readouterr().err


def test_peers_and_log(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    _run(tmp_path, "--as", "alice", "send", "--to", "bob", "hi")
    capsys.readouterr()
    assert _run(tmp_path, "--as", "alice", "peers", "--json") == 0
    peer = json.loads(capsys.readouterr().out)
    assert (peer["name"], peer["live"], peer["unread_by_them"], peer["state"]) == (
        "bob",
        False,
        1,
        "offline",
    )
    assert _run(tmp_path, "log") == 0
    out = capsys.readouterr().out
    assert "alice -> bob [text]" in out
    assert "    hi" in out


def test_errors_go_to_stderr_with_exit_1(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("AGENT_BUS_AS", raising=False)
    monkeypatch.delenv("AGENT_BUS_NAME", raising=False)
    monkeypatch.delenv("CLAUDE_PLUGIN_OPTION_AGENT_NAME", raising=False)
    assert _run(tmp_path, "--as", "alice", "send", "--to", "alice", "x") == 1
    assert "yourself" in capsys.readouterr().err
    assert _run(tmp_path, "inbox") == 1
    assert "agent name is not set" in capsys.readouterr().err


def test_codex_wrapper_puts_only_this_session_on_the_bus(tmp_path: Path) -> None:
    from agent_bus import config
    from agent_bus.cli import codex_argv

    cfg = config.load(
        {"AGENT_BUS_NAME": "codex", "AGENT_BUS_HUB": "https://hub.example"},
        bus_dir=str(tmp_path),
    )
    argv = codex_argv(cfg, "/bin/codex", ["--", "-m", "gpt-x"])
    assert argv[:2] == ["/bin/codex", "--no-daemon"]
    overrides = dict(argv[i + 1].split("=", 1) for i, a in enumerate(argv) if a == "-c")
    env = overrides["mcp_servers.agent-bus.env"]
    for pair in (
        'AGENT_BUS_SESSION = "1"',
        'AGENT_BUS_CHANNEL = "codex"',
        'AGENT_BUS_NAME = "codex"',
        'AGENT_BUS_HUB = "https://hub.example"',
        'AGENT_BUS_CODEX_BIN = "/bin/codex"',
    ):
        assert pair in env
    assert overrides["mcp_servers.agent-bus.args"] == '["-m", "agent_bus", "serve"]'
    assert argv[-3:-1] == ["-m", "gpt-x"]
    assert 'agent "codex"' in argv[-1]


def test_claude_wrapper_keeps_the_environment_and_loads_the_channel(tmp_path: Path) -> None:
    out = tmp_path / "claude-run.json"
    fake = tmp_path / "bin" / "claude"
    fake.parent.mkdir()
    fake.write_text(
        "#!/usr/bin/env python3\n"
        "import json, os, sys\n"
        f"json.dump({{'argv': sys.argv[1:], 'env': dict(os.environ)}}, open({str(out)!r}, 'w'))\n"
    )
    fake.chmod(0o755)
    venv_bin = str(Path(sys.prefix) / "bin")
    env = {
        "PATH": os.pathsep.join([venv_bin, str(fake.parent), "/usr/bin", "/bin"]),
        "HOME": str(tmp_path),
        "CLAUDE_CONFIG_DIR": "/accounts/second",
        "VIRTUAL_ENV": sys.prefix,
        "UV_PROJECT_ENVIRONMENT": sys.prefix,
    }
    done = subprocess.run(
        [
            sys.executable,
            "-m",
            "agent_bus",
            "--as",
            "zed",
            "--hub",
            "https://hub.example/",
            "claude",
            "--",
            "--model",
            "sonnet",
        ],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert done.returncode == 0, done.stderr
    run = json.loads(out.read_text())
    assert run["argv"] == [
        "--allowedTools",
        "mcp__plugin_agent-bus_bus",
        "--dangerously-load-development-channels",
        "plugin:agent-bus@agent-bus-dev",
        "--model",
        "sonnet",
    ]
    assert run["env"]["CLAUDE_CONFIG_DIR"] == "/accounts/second"
    assert run["env"]["AGENT_BUS_SESSION"] == "1"
    assert run["env"]["AGENT_BUS_AS"] == "zed"
    assert run["env"]["AGENT_BUS_VIA"] == "https://hub.example"
    assert "VIRTUAL_ENV" not in run["env"]
    assert "UV_PROJECT_ENVIRONMENT" not in run["env"]
    assert venv_bin not in run["env"]["PATH"].split(os.pathsep)


def test_session_env_keeps_what_is_not_ours() -> None:
    from agent_bus.cli import session_env

    env = session_env(
        {"VIRTUAL_ENV": "/elsewhere/venv", "PATH": "/a:/b", "CLAUDE_CONFIG_DIR": "/x"}
    )
    assert env == {"VIRTUAL_ENV": "/elsewhere/venv", "PATH": "/a:/b", "CLAUDE_CONFIG_DIR": "/x"}


AGENT_BUS_ENV = (
    "AGENT_BUS_AS",
    "AGENT_BUS_NAME",
    "AGENT_BUS_VIA",
    "AGENT_BUS_HUB",
    "AGENT_BUS_DIR",
    "CLAUDE_PLUGIN_OPTION_AGENT_NAME",
    "CLAUDE_PLUGIN_OPTION_HUB_URL",
    "CLAUDE_PLUGIN_OPTION_BUS_DIR",
)
HUB = "https://hub.example"


@pytest.fixture
def clean_env(monkeypatch: pytest.MonkeyPatch) -> pytest.MonkeyPatch:
    for key in AGENT_BUS_ENV:
        monkeypatch.delenv(key, raising=False)
    return monkeypatch


def test_session_options_go_before_or_after_the_command(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], clean_env: pytest.MonkeyPatch
) -> None:
    assert main(["send", "--bus-dir", str(tmp_path), "--as", "alice", "--to", "bob", "hi"]) == 0
    msg_id = capsys.readouterr().out.strip()
    assert main(["--as", "carol", "inbox", "--as", "bob", "--bus-dir", str(tmp_path)]) == 0
    assert msg_id in capsys.readouterr().out


def test_help_lists_commands_by_section_and_hides_internal_ones(
    capsys: pytest.CaptureFixture[str],
) -> None:
    with pytest.raises(SystemExit):
        main(["--help"])
    out = capsys.readouterr().out
    for heading in ("Messages:", "Sessions:", "Hub:", "Hub administration:"):
        assert heading in out
    assert "hub login" in out
    for hidden in ("serve", "hook", "hub-token", "tail", "==SUPPRESS=="):
        assert hidden not in out
    assert "  sync " not in out


def test_log_shows_the_newest_events_and_tail_still_shows_all(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    for i in range(3):
        _run(tmp_path, "--as", "alice", "send", "--to", "bob", f"m{i}")
    capsys.readouterr()
    assert _run(tmp_path, "log", "-n", "1") == 0
    out = capsys.readouterr().out
    assert "m2" in out
    assert "m1" not in out
    assert _run(tmp_path, "tail") == 0
    done = capsys.readouterr()
    assert all(f"m{i}" in done.out for i in range(3))
    assert "'tail' is now 'agent-bus log'" in done.err


def _hello(agent: str) -> object:
    return lambda self: {"agent": agent, "ws": "", "capabilities": ["thread"]}


def _login(monkeypatch: pytest.MonkeyPatch, token: str, *argv: str) -> int:
    monkeypatch.setattr(sys, "stdin", __import__("io").StringIO(token + "\n"))
    return main(argv)


def test_hub_login_takes_the_agent_name_from_the_hub(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], clean_env: pytest.MonkeyPatch
) -> None:
    clean_env.setattr("agent_bus.remote.HubApi.hello", _hello("alice"))
    code = _login(clean_env, "ab_secret", "hub", "login", "--hub", HUB, "--bus-dir", str(tmp_path))
    assert code == 0
    path = tmp_path / "hubs" / "hub.example" / "alice" / "token"
    assert path.read_text() == "ab_secret\n"
    assert path.stat().st_mode & 0o777 == 0o600
    assert f"logged in to {HUB} as alice" in capsys.readouterr().out


def test_hub_login_refuses_a_token_of_another_agent(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], clean_env: pytest.MonkeyPatch
) -> None:
    clean_env.setattr("agent_bus.remote.HubApi.hello", _hello("alice"))
    argv = ["--bus-dir", str(tmp_path), "--hub", HUB, "--as", "bob", "hub", "login"]
    assert _login(clean_env, "ab_secret", *argv) == 1
    assert "belongs to alice, not bob" in capsys.readouterr().err
    assert not (tmp_path / "hubs").exists()
    assert _login(clean_env, "", "--bus-dir", str(tmp_path), "--hub", HUB, "hub", "login") == 1
    assert "no token on stdin" in capsys.readouterr().err
    assert _login(clean_env, "ab_x", "--bus-dir", str(tmp_path), "hub", "login") == 1
    assert "no hub: pass --hub" in capsys.readouterr().err


def test_hub_token_is_an_old_name_for_hub_login(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], clean_env: pytest.MonkeyPatch
) -> None:
    clean_env.setattr("agent_bus.remote.HubApi.hello", _hello("alice"))
    clean_env.setenv("AGENT_BUS_HUB", HUB)
    clean_env.setenv("AGENT_BUS_NAME", "alice")
    assert _login(clean_env, "ab_secret", "--bus-dir", str(tmp_path), "hub-token") == 0
    assert "'hub-token' is now 'agent-bus hub login'" in capsys.readouterr().err
    assert (tmp_path / "hubs" / "hub.example" / "alice" / "token").exists()


def test_hub_status_list_and_logout(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], clean_env: pytest.MonkeyPatch
) -> None:
    clean_env.setattr("agent_bus.remote.HubApi.hello", _hello("alice"))
    base = ["--bus-dir", str(tmp_path)]

    assert main([*base, "--as", "alice", "hub", "status"]) == 0
    out = capsys.readouterr().out
    assert "bus:    local" in out
    assert "agent:  alice (from --as)" in out

    clean_env.setenv("AGENT_BUS_HUB", HUB)
    clean_env.setenv("AGENT_BUS_NAME", "alice")
    assert main([*base, "hub", "status"]) == 1
    out = capsys.readouterr().out
    assert f"hub:    {HUB} (from AGENT_BUS_HUB)" in out
    assert "agent:  alice (from AGENT_BUS_NAME)" in out
    assert "token:  missing" in out
    assert f"agent-bus hub login --hub {HUB}" in out

    assert _login(clean_env, "ab_a", *base, "hub", "login") == 0
    assert _login(clean_env, "ab_b", *base, "hub", "login", "--as", "bob") == 1
    capsys.readouterr()
    assert main([*base, "hub", "status"]) == 0
    out = capsys.readouterr().out
    assert "mirror: empty" in out
    assert "the hub accepts the token as alice" in out

    clean_env.setattr("agent_bus.remote.HubApi.hello", _hello("carol"))
    assert main([*base, "hub", "status"]) == 1
    assert "belongs to carol, not alice" in capsys.readouterr().out

    (tmp_path / "hubs" / "other.example" / "bob").mkdir(parents=True)
    assert main([*base, "hub", "list"]) == 0
    assert capsys.readouterr().out.splitlines() == [
        f"* {HUB}  alice  token ok",
        "  https://other.example  bob  token missing",
    ]

    assert main([*base, "hub", "logout"]) == 0
    assert "deleted" in capsys.readouterr().out
    assert not (tmp_path / "hubs" / "hub.example" / "alice" / "token").exists()
    assert main([*base, "hub", "logout"]) == 0
    assert "no token at" in capsys.readouterr().out


def test_sync_is_an_old_name_for_hub_sync(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], clean_env: pytest.MonkeyPatch
) -> None:
    assert _run(tmp_path, "sync") == 1
    err = capsys.readouterr().err
    assert "'sync' is now 'agent-bus hub sync'" in err
    assert "no hub: pass --hub" in err


def test_claude_wrapper_takes_flags_after_the_command(
    tmp_path: Path,
) -> None:
    out = tmp_path / "claude-run.json"
    fake = tmp_path / "bin" / "claude"
    fake.parent.mkdir()
    fake.write_text(
        "#!/usr/bin/env python3\n"
        "import json, os, sys\n"
        f"json.dump({{'argv': sys.argv[1:], 'env': dict(os.environ)}}, open({str(out)!r}, 'w'))\n"
    )
    fake.chmod(0o755)
    base = {"PATH": os.pathsep.join([str(fake.parent), "/usr/bin", "/bin"]), "HOME": str(tmp_path)}

    def launch(env: dict[str, str], *argv: str) -> dict[str, object]:
        done = subprocess.run(
            [sys.executable, "-m", "agent_bus", *argv],
            env={**base, **env},
            capture_output=True,
            text=True,
            timeout=30,
        )
        assert done.returncode == 0, done.stderr
        result: dict[str, object] = json.loads(out.read_text())
        return result

    run = launch({}, "claude", "--as", "zed", "--hub", HUB, "--", "-p", "hi")
    assert run["argv"][-2:] == ["-p", "hi"]  # type: ignore[index]
    env = run["env"]
    assert (env["AGENT_BUS_AS"], env["AGENT_BUS_VIA"]) == ("zed", HUB)  # type: ignore[index]

    # The shell's own values are left to the manifest and the hooks, as before.
    run = launch({"AGENT_BUS_NAME": "amy", "AGENT_BUS_HUB": HUB}, "claude")
    assert "AGENT_BUS_AS" not in run["env"]  # type: ignore[operator]
    assert "AGENT_BUS_VIA" not in run["env"]  # type: ignore[operator]


def test_codex_takes_session_options_after_the_command() -> None:
    from agent_bus.cli import build_parser

    args = build_parser().parse_args(["codex", "--as", "z", "--hub", HUB, "--", "-m", "x"])
    assert (args.agent, args.hub, args.codex_args) == ("z", HUB, ["-m", "x"])
