"""Runtime configuration, resolved from arguments then environment.

Precedence for each value: explicit argument, then `AGENT_BUS_*`, then the
plugin's `CLAUDE_PLUGIN_OPTION_*` (exported to hooks), then the default. An
empty value or an unsubstituted `${...}` placeholder counts as unset.

The agent name has one more source ahead of `AGENT_BUS_NAME`: `AGENT_BUS_AS`,
a per-session override from the launching shell. The manifest's `env` block
sets `AGENT_BUS_NAME` for the server from the account's `agent_name`, which
overrides the shell's value, so a shell `AGENT_BUS_NAME` would reach only the
hooks. `AGENT_BUS_AS` is absent from that block and reaches both.

`channel` says how messages reach the session (AGENT_BUS_CHANNEL):
`claude` (1, the default) pushes them over Claude Code's channel; `inbox`
(0) pushes nothing and never takes the channel, so the model reads them
with the inbox tool; `codex` queues each one into the Codex session with
`codex queue`, which `agent-bus codex` sets up.

`hub` is the hub's HTTP address (PLAN.md, v2). Set, it replaces the local
directory as the bus; the token comes from a file, never from here. Like the
name, it has a per-session override ahead of `AGENT_BUS_HUB`: `AGENT_BUS_VIA`,
which the manifest's `env` block does not set from `hub_url`.
"""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Literal
from urllib.parse import urlparse

from agent_bus.models import check_agent_name

DEFAULT_RATE_LIMIT = 30
DEFAULT_RATE_WINDOW_SECONDS = 300.0

DEFAULT_BUS_DIR = "~/.agent-bus"
SESSION_OPT_IN = "AGENT_BUS_SESSION"

type Channel = Literal["claude", "inbox", "codex"]
CHANNELS: dict[str, Channel] = {"1": "claude", "0": "inbox", "codex": "codex"}


@dataclass(frozen=True)
class Config:
    bus_dir: Path
    agent: str | None
    rate_limit: int
    rate_window: float
    on_bus: bool
    """True only for a session launched with AGENT_BUS_SESSION=1."""
    hub: str | None = None
    """The hub's https address, or None for the local bus."""
    channel: Channel = "claude"
    """How messages reach the session; see the module docstring."""
    voice_log: Path | None = None
    """Where `agent-bus web` records dictated phrases (AGENT_BUS_VOICE_LOG); None: nowhere."""
    voice_log_audio: bool = False
    """Whether the log also keeps the sound of each phrase (AGENT_BUS_VOICE_LOG_AUDIO=1)."""

    def require_agent(self) -> str:
        if self.agent is None:
            raise ValueError(
                "agent name is not set: pass --as, or set AGENT_BUS_AS, AGENT_BUS_NAME"
                " or the plugin's agent_name"
            )
        return self.agent


DIR_KEYS = ("AGENT_BUS_DIR", "CLAUDE_PLUGIN_OPTION_BUS_DIR")
AGENT_KEYS = ("AGENT_BUS_AS", "AGENT_BUS_NAME", "CLAUDE_PLUGIN_OPTION_AGENT_NAME")
HUB_KEYS = ("AGENT_BUS_VIA", "AGENT_BUS_HUB", "CLAUDE_PLUGIN_OPTION_HUB_URL")


def _set(env: Mapping[str, str], key: str) -> str | None:
    value = env.get(key, "").strip()
    return value if value and not value.startswith("${") else None


def _pick(env: Mapping[str, str], *keys: str) -> str | None:
    for key in keys:
        if (value := _set(env, key)) is not None:
            return value
    return None


def origin(env: Mapping[str, str], keys: tuple[str, ...]) -> str | None:
    """The first of `keys` that `load` would take a value from, if any."""
    return next((key for key in keys if _set(env, key) is not None), None)


def load(
    env: Mapping[str, str] | None = None,
    *,
    bus_dir: str | None = None,
    agent: str | None = None,
    hub: str | None = None,
) -> Config:
    env = os.environ if env is None else env
    raw_dir = bus_dir or _pick(env, *DIR_KEYS)
    raw_agent = agent or _pick(env, *AGENT_KEYS)
    raw_limit = _pick(env, "AGENT_BUS_RATE_LIMIT", "CLAUDE_PLUGIN_OPTION_RATE_LIMIT")
    raw_window = _pick(env, "AGENT_BUS_RATE_WINDOW", "CLAUDE_PLUGIN_OPTION_RATE_WINDOW_SECONDS")
    raw_hub = hub or _pick(env, *HUB_KEYS)
    raw_voice_log = _pick(env, "AGENT_BUS_VOICE_LOG")
    voice_log_audio = _pick(env, "AGENT_BUS_VOICE_LOG_AUDIO") == "1"
    if voice_log_audio and raw_voice_log is None:
        raise ValueError("AGENT_BUS_VOICE_LOG_AUDIO needs AGENT_BUS_VOICE_LOG=<file>")
    raw_channel = (_pick(env, "AGENT_BUS_CHANNEL") or "1").lower()
    if raw_channel not in CHANNELS:
        raise ValueError(f"AGENT_BUS_CHANNEL must be 1, 0 or codex, got {raw_channel!r}")
    limit = DEFAULT_RATE_LIMIT if raw_limit is None else int(float(raw_limit))
    window = DEFAULT_RATE_WINDOW_SECONDS if raw_window is None else float(raw_window)
    if limit < 1:
        raise ValueError(f"rate limit must be at least 1 message, got {raw_limit!r}")
    if window <= 0:
        raise ValueError(f"rate window must be positive, got {raw_window!r}")
    hub = raw_hub.rstrip("/") if raw_hub else None
    if hub is not None:
        parsed = urlparse(hub)
        if parsed.scheme != "https" or not parsed.hostname:
            raise ValueError(f"hub must be an https:// address, got {raw_hub!r}")
    return Config(
        bus_dir=Path(raw_dir or DEFAULT_BUS_DIR).expanduser(),
        agent=check_agent_name(raw_agent) if raw_agent else None,
        rate_limit=limit,
        rate_window=window,
        on_bus=env.get(SESSION_OPT_IN, "").strip() == "1",
        hub=hub,
        channel=CHANNELS[raw_channel],
        voice_log=Path(raw_voice_log).expanduser() if raw_voice_log else None,
        voice_log_audio=voice_log_audio,
    )
