"""`agent-bus hub <action>`: this machine's connection to a hub.

`login` stores a token after the hub confirms whose it is, `status` says
which hub and agent a command would use and whether that works, `list`
shows the tokens kept on this machine, `logout` deletes one, and `sync`
brings the local mirror up to date when no server is running.

A token lives in `<bus dir>/hubs/<hub host>/<agent>/token` (remote.hub_home),
so one machine can hold several agents on several hubs.
"""

from __future__ import annotations

import os
import stat
from collections.abc import Mapping
from pathlib import Path
from typing import TextIO, cast

from agent_bus import config
from agent_bus.bus import BusError
from agent_bus.models import check_agent_name

LOGIN_HINT = "agent-bus hub login --hub {hub}"


def require_hub(cfg: config.Config) -> str:
    if cfg.hub is None:
        raise BusError("no hub: pass --hub <https address>, or set AGENT_BUS_HUB")
    return cfg.hub


def login(cfg: config.Config, stdin: TextIO) -> int:
    from agent_bus.remote import TOKEN_NAME, HubApi, hub_home, write_token

    hub = require_hub(cfg)
    token = stdin.read().strip()
    if not token:
        raise BusError("no token on stdin")
    agent = check_agent_name(str(HubApi(hub, token).hello().get("agent", "")))
    if cfg.agent is not None and cfg.agent != agent:
        raise BusError(f"this token belongs to {agent}, not {cfg.agent}; nothing was saved")
    path = hub_home(cfg.bus_dir, hub, agent) / TOKEN_NAME
    write_token(path, token)
    print(f"logged in to {hub} as {agent}; token saved to {path}")
    return 0


def logout(cfg: config.Config) -> int:
    from agent_bus.remote import TOKEN_NAME, hub_home

    path = hub_home(cfg.bus_dir, require_hub(cfg), cfg.require_agent()) / TOKEN_NAME
    if not path.exists():
        print(f"no token at {path}")
        return 0
    path.unlink()
    print(f"deleted {path}; the local mirror next to it stays")
    return 0


def sync(cfg: config.Config) -> int:
    from agent_bus.backend import open_backend
    from agent_bus.remote import HubStore

    require_hub(cfg)
    store = cast(HubStore, open_backend(cfg).store)
    print(f"{store.sync()} new events")
    return 0


def token_state(path: Path) -> str:
    """`ok`, `missing`, `empty` or `readable by others`: what read_token would say."""
    try:
        mode = path.stat().st_mode
        size = path.stat().st_size
    except FileNotFoundError:
        return "missing"
    if mode & (stat.S_IRWXG | stat.S_IRWXO):
        return "readable by others"
    return "ok" if size else "empty"


def list_tokens(cfg: config.Config) -> int:
    from urllib.parse import urlparse

    from agent_bus.remote import TOKEN_NAME

    root = cfg.bus_dir / "hubs"
    current = (urlparse(cfg.hub).hostname, cfg.agent) if cfg.hub else None
    found = sorted(p for p in root.glob("*/*") if p.is_dir()) if root.is_dir() else []
    if not found:
        print(f"no hubs under {root}; add one with agent-bus hub login --hub <address>")
        return 0
    for home in found:
        host, agent = home.parent.name, home.name
        mark = "*" if (host, agent) == current else " "
        print(f"{mark} https://{host}  {agent}  token {token_state(home / TOKEN_NAME)}")
    return 0


def _from(flag: str | None, flag_name: str, env: Mapping[str, str], keys: tuple[str, ...]) -> str:
    if flag:
        return flag_name
    return config.origin(env, keys) or "default"


def status(
    cfg: config.Config,
    *,
    agent_flag: str | None,
    hub_flag: str | None,
    dir_flag: str | None,
    env: Mapping[str, str] | None = None,
) -> int:
    """Print what a command would use and whether it works; exit 1 on any problem."""
    from agent_bus.remote import TOKEN_NAME, HubApi, hub_home, mirror_last_seq, read_token

    env = os.environ if env is None else env
    dir_from = _from(dir_flag, "--bus-dir", env, config.DIR_KEYS)
    agent_from = _from(agent_flag, "--as", env, config.AGENT_KEYS)
    if cfg.hub is None:
        print(f"bus:    local, {cfg.bus_dir} (from {dir_from})")
    else:
        print(f"hub:    {cfg.hub} (from {_from(hub_flag, '--hub', env, config.HUB_KEYS)})")
        print(f"dir:    {cfg.bus_dir} (from {dir_from})")
    if cfg.agent is None:
        print("agent:  not set; pass --as, or set AGENT_BUS_AS or AGENT_BUS_NAME")
        return 1
    print(f"agent:  {cfg.agent} (from {agent_from})")
    if cfg.hub is None:
        return 0

    home = hub_home(cfg.bus_dir, cfg.hub, cfg.agent)
    path = home / TOKEN_NAME
    state = token_state(path)
    if state != "ok":
        print(f"token:  {state}, {path}; store one with {LOGIN_HINT.format(hub=cfg.hub)}")
        return 1
    print(f"token:  {path}")
    last = mirror_last_seq(home)
    print("mirror: empty" if last is None else f"mirror: up to seq {last}")
    try:
        owner = HubApi(cfg.hub, read_token(path), timeout=10.0).hello().get("agent")
    except BusError as exc:
        print(f"check:  {exc}")
        return 1
    if owner != cfg.agent:
        print(f"check:  the hub says this token belongs to {owner}, not {cfg.agent}")
        return 1
    print(f"check:  the hub accepts the token as {owner}")
    return 0
