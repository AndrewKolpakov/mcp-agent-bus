"""Dictation: the correction guard, the two child processes and the model download."""

from __future__ import annotations

import hashlib
import http.server
import json
import sys
import threading
import time
import wave
from collections.abc import Iterator
from pathlib import Path

import pytest

from agent_bus import config
from agent_bus.voice import (
    NotReadyError,
    Polisher,
    Recognizer,
    Voice,
    VoiceError,
    VoiceLog,
    borrow,
    entries,
    faithful,
    protected,
    reconcile,
    respell,
    without_echo,
)
from agent_bus.voice_worker import download

FAKE_WORKER = """\
import json, os, sys, time
if sys.argv[1] == "fail":
    print(json.dumps({"failed": "нет модели"}), flush=True); sys.exit(1)
print(json.dumps({"status": "загрузка 5%"}), flush=True)
time.sleep(float(sys.argv[1]))
print(json.dumps({"ready": True}), flush=True)
while line := sys.stdin.buffer.readline():
    n = json.loads(line)["bytes"]
    pcm = sys.stdin.buffer.read(n)
    if pcm[:1] == b"!":
        sys.exit(3)
    print(json.dumps({"text": f"{len(pcm)} байт", "raw": "сырой"}), flush=True)
"""

FAKE_CLAUDE = """\
import json, pathlib, sys
log = pathlib.Path(sys.argv[1])
def say(**e): print(json.dumps(e), flush=True)
with log.open("a") as f: f.write("START\\n")
for line in sys.stdin:
    e = json.loads(line); text = e["message"]["content"]
    with log.open("a") as f: f.write(json.dumps([text, e.get("client_composed", False)]) + "\\n")
    if text == "/clear":
        say(type="system"); say(type="result", result=""); continue
    draft = text.split("<draft>")[1].split("</draft>")[0]
    if draft == "умри": sys.exit(1)
    if draft == "эхо" and "<before>" in text:
        say(type="result", result="Что было раньше эхо было"); continue
    if draft == "ошибка": say(type="result", is_error=True, result="limit reached"); continue
    say(type="assistant")
    say(type="result", result=draft.replace("пайтест", "pytest").replace("лишнее ", "")
        .replace("stage", "STG"))
"""


def wait_ready(recognizer: Recognizer, pcm: bytes = b"\0\0") -> str:
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        try:
            return recognizer.transcribe(pcm)[0]
        except NotReadyError:
            time.sleep(0.02)
    raise AssertionError("the worker never got ready")


@pytest.fixture
def worker(tmp_path: Path) -> Path:
    path = tmp_path / "worker.py"
    path.write_text(FAKE_WORKER)
    return path


@pytest.fixture
def polisher(tmp_path: Path) -> Iterator[Polisher]:
    script = tmp_path / "claude.py"
    script.write_text(FAKE_CLAUDE)
    made = Polisher(tmp_path / "glossary.txt", [sys.executable, str(script), str(tmp_path / "log")])
    yield made
    made.stop()


@pytest.mark.parametrize(
    ("draft", "text"),
    [
        ("прогони пайтест и раф", "Прогони pytest и ruff."),
        ("про Agent Pass веб и Agent Pass Hub", "про agent-bus web и AGENT_BUS_HUB"),
        ("что темплейт ямл проходит", "что template.yaml проходит"),
        ("в отдельном ворктрии", "в отдельном worktree"),
        ("запусти клодкоу", "запусти Claude Code"),
        ("one end point", "one endpoint"),
        ("отправят аск", "отправят ack"),
        ("положи в джейсон", "положи в JSON"),
        ("упал си ай", "упал CI"),
        ("пиши в эйч ти эм эл", "пиши в HTML"),
        ("если 2 клиента", "если два клиента"),
        ("Что там пишет Каринина?", "Что там пишет Калинина?"),
        ("э сделай ребейз", "Сделай rebase."),
    ],
)
def test_a_respelled_phrase_is_faithful(draft: str, text: str) -> None:
    assert faithful(draft, text)


@pytest.mark.parametrize(
    ("draft", "text"),
    [
        ("раздел про Agent Pass веб и пример", "раздел про agent-bus и пример"),
        ("Передай этот пул-реквест Жене Левченко.", "Передай этот пулл-реквест Левченко."),
        ("Что там пишет Каринина?", "<draft>Что там пишет Каринина?</draft>"),
        ("Что там пишет Каринина?", "Что там пишет Каринина?\n\nОшибок нет."),
        ("Не удаляй ветку", "Удаляй ветку"),
        ("Удаляй ветку", "Не удаляй ветку"),
        ("какая версия питона", "Версия Python 3.12"),
        ("поправь тест", "напиши код"),
        ("проверь", ""),
    ],
)
def test_a_phrase_that_lost_or_gained_words_is_not(draft: str, text: str) -> None:
    assert not faithful(draft, text)


GLOSSARY = """\
PROD: прод
production: продакшен
STG: стг
stage: стейдж
agent: эджент
agent-bus: эйджент бас, агент бас
AGENT_BUS_HUB
Lambda: лямбда
ack: ак
Codex: кодекс
template.yaml
Левченко: фамилия не склоняется
"""


@pytest.mark.parametrize(
    ("text", "want"),
    [
        ("Проверь прод и стейдж.", "Проверь PROD и stage."),
        ("Продакшн работает или нет?", "production работает или нет?"),
        ("Что на проде и на стг?", "Что на PROD и на STG?"),
        ("про Агент-бас и эджент", "про agent-bus и agent"),
        ("не мешать кодексу, обнови лямбду", "не мешать Codex, обнови Lambda"),
        ("Я продам пруд и продукт", "Я продам пруд и продукт"),
        ("агент. Бас так и гудит, как вчера", "агент. Бас так и гудит, как вчера"),
        ("Передай Левченко", "Передай Левченко"),
        ("раздел Agent Pass веб и Agent Pass Hub", "раздел agent-bus веб и AGENT_BUS_HUB"),
        ("новая продукция и продуктовая база", "новая продукция и продуктовая база"),
        ("", ""),
    ],
)
def test_glossary_matches_are_spelled_its_way(text: str, want: str) -> None:
    assert respell(text, entries(GLOSSARY)) == want


@pytest.mark.parametrize(
    ("text", "raw", "want"),
    [
        ("Состояние продав.", "состояние прода", "Состояние PROD."),
        ("Это в свлаке от Рощиной.", "это в слаке от рощиной", "Это в Slack от Рощиной."),
        ("Что там в слове?", "что там в слаке", "Что там в слове?"),
        ("Проверь PROD.", "проверь прод", "Проверь PROD."),
        ("Отправь 2 письма", "отправь два письма", "Отправь 2 письма"),
        ("Всё готово.", "", "Всё готово."),
    ],
)
def test_a_glossary_word_only_the_plain_text_has_is_taken(text: str, raw: str, want: str) -> None:
    known = entries(GLOSSARY + "Slack: слак\n")
    assert respell(borrow(text, raw, known), known) == want


def test_recognizer_says_it_is_loading_then_answers(worker: Path) -> None:
    recognizer = Recognizer([sys.executable, str(worker), "0.3"])
    try:
        with pytest.raises(NotReadyError):
            recognizer.transcribe(b"\0\0")
        assert wait_ready(recognizer, b"\0" * 640) == "640 байт"
    finally:
        recognizer.stop()


def test_recognizer_reports_a_failed_load_and_can_be_started_again(worker: Path) -> None:
    recognizer = Recognizer([sys.executable, str(worker), "fail"])
    try:
        for _ in range(2):
            with pytest.raises(VoiceError, match="нет модели"):
                wait_ready(recognizer)
    finally:
        recognizer.stop()


def test_recognizer_restarts_after_its_process_died(worker: Path) -> None:
    recognizer = Recognizer([sys.executable, str(worker), "0"])
    try:
        assert wait_ready(recognizer) == "2 байт"
        with pytest.raises(VoiceError, match="остановился"):
            recognizer.transcribe(b"!!")
        assert wait_ready(recognizer) == "2 байт"
    finally:
        recognizer.stop()


def test_polisher_clears_the_history_after_each_phrase(polisher: Polisher, tmp_path: Path) -> None:
    assert polisher.polish("прогони пайтест") == "прогони pytest"
    assert polisher.polish("и пайтест", before="прогони", thread="a: @x") == "и pytest"
    polisher.stop()
    log = (tmp_path / "log").read_text().splitlines()
    assert log[0] == "START"
    assert log.count("START") == 1
    assert [line.startswith('["/clear", false') for line in log[1:4]] == [False, True, False]
    assert all(line.endswith("true]") for line in (log[1], log[3]))
    assert "<thread>" in log[3]
    assert "<before>" in log[3]


def test_polisher_refuses_a_correction_that_lost_a_word(polisher: Polisher) -> None:
    with pytest.raises(VoiceError, match="изменила слова"):
        polisher.polish("удали лишнее слово")
    assert polisher.polish("пайтест") == "pytest"


NAMES = "STG: стг\nstage: стейдж\nSlack: слак\nРощина: ощина\nКалинина: каринина\nКалинин\n"


@pytest.mark.parametrize(
    ("draft", "text", "want"),
    [
        (
            "сообщение в сваке от Рощиной.",
            "Сообщение в Slack от Калининой.",
            "Сообщение в Slack от Рощиной.",
        ),
        ("Надя Ощина тут", "Надя Рощина тут.", "Надя Рощина тут."),
        ("пишет Каринина", "Пишет Калинина", "Пишет Калинина"),
        ("скажи Рощина", "Скажи Рощиной", "Скажи Рощиной"),
        ("обнови stage и ребейз", "Обнови STG и rebase.", "Обнови stage и rebase."),
        ("от Петровой", "от Калининой", "от Петровой"),
        ("от Рощиной и всё", "от Калининой", "от Рощиной и всё"),
        ("и от Рощиной всё", "от Калининой всё", None),
    ],
)
def test_a_swapped_name_is_put_back_and_the_rest_is_kept(
    draft: str, text: str, want: str | None
) -> None:
    assert reconcile(draft, text, protected(NAMES)) == want


@pytest.mark.parametrize(
    ("text", "before", "want"),
    [
        ("Проверь-ка алерты на PROD сейчас", "Проверь-ка алерты на", "PROD сейчас"),
        ("Второе. И третье.", "Первое. Второе.", "И третье."),
        ("И третье.", "Первое. Второе.", "И третье."),
        ("Второе.", "Первое. Второе.", "Второе."),
        ("И третье.", "", "И третье."),
    ],
)
def test_the_text_before_a_phrase_is_cut_from_its_correction(
    text: str, before: str, want: str
) -> None:
    assert without_echo(text, before) == want


def test_polisher_asks_again_without_context_when_it_got_into_the_answer(
    polisher: Polisher, tmp_path: Path
) -> None:
    assert polisher.polish("эхо", before="Что было раньше", thread="а: б") == "эхо"
    asked = [x for x in (tmp_path / "log").read_text().splitlines() if "<draft>" in x]
    assert [json.loads(x)[0] for x in asked][1:] == ["<draft>эхо</draft>"]


def test_polisher_puts_back_a_swapped_glossary_word(polisher: Polisher) -> None:
    polisher.glossary.write_text("STG: стг\nstage: стейдж\n")
    assert polisher.polish("пайтест на stage") == "pytest на stage"


def test_polisher_survives_an_error_and_a_dead_process(polisher: Polisher) -> None:
    with pytest.raises(VoiceError, match="limit reached"):
        polisher.polish("ошибка")
    with pytest.raises(VoiceError, match="остановился"):
        polisher.polish("умри")
    assert polisher.polish("пайтест") == "pytest"


def test_polisher_restarts_when_the_glossary_changes(polisher: Polisher, tmp_path: Path) -> None:
    polisher.polish("раз")
    polisher.polish("раз")
    polisher.glossary.write_text("Codex: кодекс\n")
    polisher.polish("раз")
    assert (tmp_path / "log").read_text().count("START") == 2


def test_the_log_has_each_phrase_and_the_refusals(polisher: Polisher, tmp_path: Path) -> None:
    log = tmp_path / "voice.jsonl"
    polisher._log = VoiceLog(log)
    polisher.polish("пайтест")
    for draft in ("удали лишнее слово", "ошибка"):
        with pytest.raises(VoiceError):
            polisher.polish(draft)
    rows = [json.loads(line) for line in log.read_text().splitlines()]
    assert [(r["draft"], r["answer"], r["refused"]) for r in rows] == [
        ("пайтест", "pytest", None),
        ("удали лишнее слово", "удали слово", "правка изменила слова"),
        ("ошибка", "", "limit reached"),
    ]
    assert log.stat().st_mode & 0o777 == 0o600
    polisher._log = VoiceLog(tmp_path / "absent" / "voice.jsonl", audio=True)
    assert polisher._log.save(b"\0\0") is None
    assert polisher.polish("пайтест") == "pytest"


def test_the_sound_of_finished_phrases_is_kept_when_asked(
    worker: Path, polisher: Polisher, tmp_path: Path
) -> None:
    pcm = b"\1\2" * 320
    for audio in (True, False):
        log = VoiceLog(tmp_path / f"voice{audio}.jsonl", audio=audio)
        recognizer = Recognizer([sys.executable, str(worker), "0"])
        voice = Voice(recognizer, polisher, log=log)
        try:
            wait_ready(recognizer)
            voice.transcribe(pcm)
            assert not log.path.exists()
            voice.transcribe(pcm, final=True)
            with pytest.raises(VoiceError):
                voice.transcribe(b"!!", final=True)
        finally:
            voice.stop()
        rows = [json.loads(line) for line in log.path.read_text().splitlines()]
        assert [r["recognized"] for r in rows] == ["640 байт", None]
        if not audio:
            assert [r["audio"] for r in rows] == [None, None]
            continue
        saved = tmp_path / "voiceTrue-audio" / rows[0]["audio"]
        with wave.open(str(saved)) as sound:
            assert (sound.getframerate(), sound.getnchannels()) == (16000, 1)
            assert sound.readframes(999) == pcm
        assert saved.stat().st_mode & 0o777 == 0o600
        assert saved.parent.stat().st_mode & 0o777 == 0o700
        assert (saved.parent / rows[1]["audio"]).exists()


def test_the_log_is_off_unless_its_variable_is_set() -> None:
    assert config.load({}).voice_log is None
    assert config.load({"AGENT_BUS_VOICE_LOG": "/x/v.jsonl"}).voice_log == Path("/x/v.jsonl")
    both = {"AGENT_BUS_VOICE_LOG": "/x/v.jsonl", "AGENT_BUS_VOICE_LOG_AUDIO": "1"}
    assert config.load(both).voice_log_audio
    with pytest.raises(ValueError, match="needs AGENT_BUS_VOICE_LOG"):
        config.load({"AGENT_BUS_VOICE_LOG_AUDIO": "1"})


def test_polisher_without_claude_says_so(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("PATH", str(tmp_path))
    with pytest.raises(VoiceError, match="claude"):
        Polisher(tmp_path / "glossary.txt").polish("раз")


def test_voice_stops_both_processes_when_idle(worker: Path, polisher: Polisher) -> None:
    recognizer = Recognizer([sys.executable, str(worker), "0"])
    voice = Voice(recognizer, polisher, idle=0.5)
    voice.start()
    wait_ready(recognizer)
    assert voice.polish("раз") == "раз"
    children = [recognizer._child, polisher._child]
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline and any(c is not None and c.alive() for c in children):
        time.sleep(0.05)
    assert [c is not None and c.alive() for c in children] == [False, False]
    voice.stop()


def test_download_resumes_a_cut_transfer_and_checks_the_sum(tmp_path: Path) -> None:
    body = bytes(range(256)) * 40
    ranges: list[str | None] = []

    class Cutting(http.server.BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            wanted = self.headers.get("Range")
            ranges.append(wanted)
            start = int(wanted[6:-1]) if wanted else 0
            self.send_response(206 if wanted else 200)
            self.send_header("Content-Length", str(len(body) - start))
            self.end_headers()
            self.wfile.write(body[start : start + 4000])

        def log_message(self, format: str, *args: object) -> None:
            pass

    server = http.server.HTTPServer(("127.0.0.1", 0), Cutting)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    url = f"http://127.0.0.1:{server.server_address[1]}/m"
    target = tmp_path / "cache" / "m.ckpt"
    seen: list[str] = []
    try:
        download(url, target, hashlib.md5(body).hexdigest(), seen.append, pause=0)
        assert target.read_bytes() == body
        assert ranges == [None, "bytes=4000-", "bytes=8000-"]
        assert seen[-1].endswith("100%")
        other = tmp_path / "other.ckpt"
        with pytest.raises(RuntimeError, match="checksum"):
            download(url, other, "0" * 32, seen.append, tries=3, pause=0)
        assert not other.exists()
    finally:
        server.shutdown()
        server.server_close()
