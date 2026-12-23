"""`server.log`: one file for the servers of all sessions, kept small.

Every session's server appends to the same file for as long as it lives, so the usual
rotation does not fit: the other processes would go on writing to the renamed file.
Here each process checks before a line whether the file is still the one it has open,
and the one that finds it full moves it aside under its lock.
"""

from __future__ import annotations

import contextlib
import fcntl
import io
import logging
import logging.handlers
import os
from pathlib import Path

MAX_BYTES = 10 * 1024 * 1024


class SharedLogHandler(logging.handlers.WatchedFileHandler):
    """Appends to `path`; at `max_bytes` it becomes `<path>.1`, in place of the last one."""

    def __init__(self, path: Path, *, max_bytes: int = MAX_BYTES) -> None:
        self.max_bytes = max_bytes
        super().__init__(path, encoding="utf-8")

    def _open(self) -> io.TextIOWrapper:
        fd = os.open(self.baseFilename, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o600)
        return os.fdopen(fd, "a", encoding="utf-8")

    def emit(self, record: logging.LogRecord) -> None:
        # A log that cannot be written must not take the server down.
        with contextlib.suppress(OSError):
            self._rotate()
        with contextlib.suppress(OSError):
            super().emit(record)

    def _rotate(self) -> None:
        path = Path(self.baseFilename)
        if path.stat().st_size < self.max_bytes:
            return
        fd = os.open(path, os.O_RDONLY)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX)
            # Another process may have moved it while this one waited for the lock.
            mine, now = os.fstat(fd), path.stat()
            if os.path.samestat(mine, now) and now.st_size >= self.max_bytes:
                path.replace(f"{path}.1")
        finally:
            os.close(fd)


class DropSuccessfulRequests(logging.Filter):
    """Drop httpx's line for each request that succeeded: a session makes several a minute.

    A refused request (4xx, 5xx) stays, and so does a line of an unknown shape.
    """

    def filter(self, record: logging.LogRecord) -> bool:
        if record.name != "httpx" or record.levelno > logging.INFO:
            return True
        # httpx: 'HTTP Request: %s %s "%s %d %s"', method, url, version, status, reason.
        args = record.args
        status = args[3] if isinstance(args, tuple) and len(args) == 5 else None
        return not (isinstance(status, int) and status < 400)
