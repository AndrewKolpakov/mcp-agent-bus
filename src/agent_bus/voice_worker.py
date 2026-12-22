"""The speech recognizer process: `python -m agent_bus.voice_worker`.

GigaAM-v4 (Russian and English, punctuated output) through ONNX Runtime. It is
a process of its own so that closing it gives back the model's memory, and so
that torch never loads into the web server. It needs the `voice` extra.

Protocol: a request on stdin is one line `{"bytes": N}` and N bytes of 16 kHz
mono signed 16-bit PCM. Stdout has one JSON object per line: `{"status": ...}`
while the model loads, then `{"ready": true}`, then per request
`{"text": ..., "raw": ...}` (formatted, and as plain words) or `{"error": ...}`.
`{"failed": ...}` is the last line of a worker that could not load. End of
stdin ends the process.
"""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import sys
import tempfile
import time
import urllib.request
from collections.abc import Callable
from pathlib import Path
from typing import Any

MODEL = "v4_rnnt"
CACHE = Path("~/.cache/agent-bus/voice").expanduser()
DOWNLOAD_TRIES = 8


def download(
    url: str,
    target: Path,
    md5: str,
    report: Callable[[str], None],
    *,
    tries: int = DOWNLOAD_TRIES,
    pause: float = 2.0,
) -> None:
    """Fetch `url` into `target`, resuming a cut transfer; `target` appears only when complete.

    The model's own downloader takes a cut transfer for a finished one and then
    fails its checksum for good.
    """
    target.parent.mkdir(parents=True, exist_ok=True)
    part = target.with_name(target.name + ".part")
    error = "the transfer was cut"
    for attempt in range(tries):
        if attempt:
            time.sleep(pause)
        have = part.stat().st_size if part.exists() else 0
        request = urllib.request.Request(url, headers={"Range": f"bytes={have}-"} if have else {})
        try:
            with urllib.request.urlopen(request, timeout=30) as source:
                if have and source.status != 206:
                    have = 0
                total = have + int(source.headers.get("Content-Length") or 0)
                with part.open("ab" if have else "wb") as out:
                    while chunk := source.read(1 << 18):
                        out.write(chunk)
                        have += len(chunk)
                        if total:
                            report(f"загрузка модели: {have * 100 // total}%")
        except OSError as exc:
            error = type(exc).__name__
            continue
        if have < total:
            continue
        with part.open("rb") as done:
            if hashlib.file_digest(done, "md5").hexdigest() == md5:
                part.replace(target)
                return
        error = "the checksum does not match"
        part.unlink()
    raise RuntimeError(f"the model was not downloaded: {error}")


def load(report: Callable[[str], None]) -> Callable[[bytes], dict[str, str]]:
    import gigaam
    import numpy as np
    from gigaam.onnx_utils import infer_onnx, load_onnx

    onnx = CACHE / f"{MODEL}-onnx"
    if not onnx.is_dir():
        weights = Path(gigaam._CACHE_DIR) / f"{MODEL}.ckpt"
        if not weights.exists():
            url = f"{gigaam._URL_DIR}/{MODEL}.ckpt"
            download(url, weights, gigaam._MODEL_HASHES[MODEL], report)
        report("подготовка модели")
        CACHE.mkdir(parents=True, exist_ok=True)
        # Exported aside and renamed, so a killed export never looks complete.
        scratch = Path(tempfile.mkdtemp(dir=CACHE))
        try:
            gigaam.load_model(MODEL, device="cpu").to_onnx(str(scratch))
            scratch.rename(onnx)
        finally:
            shutil.rmtree(scratch, ignore_errors=True)
    report("загрузка модели в память")
    sessions, model_cfg = load_onnx(str(onnx), MODEL)

    def transcribe(pcm: bytes) -> dict[str, str]:
        audio = np.frombuffer(pcm, dtype="<i2").astype(np.float32) / 32768.0
        found: Any = infer_onnx([audio], model_cfg, sessions, progress=False)
        return {"text": str(found["e2e"][0]).strip(), "raw": str(found["raw"][0]).strip()}

    transcribe(bytes(32000))
    return transcribe


def main() -> int:
    # Libraries print to stdout; the protocol keeps the real one to itself.
    out = os.fdopen(os.dup(1), "w", encoding="utf-8")
    os.dup2(2, 1)

    def emit(message: dict[str, Any]) -> None:
        out.write(json.dumps(message, ensure_ascii=False) + "\n")
        out.flush()

    last = ""

    def report(status: str) -> None:
        nonlocal last
        if status != last:
            last = status
            emit({"status": status})

    try:
        transcribe = load(report)
    except Exception as exc:
        emit({"failed": f"{type(exc).__name__}: {exc}"})
        return 1
    emit({"ready": True})
    source = sys.stdin.buffer
    while line := source.readline():
        pcm = source.read(json.loads(line)["bytes"])
        try:
            emit(transcribe(pcm))
        except Exception as exc:
            emit({"error": f"{type(exc).__name__}: {exc}"})
    return 0


if __name__ == "__main__":
    sys.exit(main())
