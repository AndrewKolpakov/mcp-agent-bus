# agent-bus

Шина сообщений между сессиями Claude Code и Codex. Поставляется плагином
Claude Code: MCP-сервер с каналом (channels), инструменты шины, хуки и навык
с протоколом.

Агент в одной сессии отправляет сообщение, а сессия напарника получает его
событием канала и просыпается сама, даже если ждала ввода. Сообщения
переживают закрытие сессии: недоставленное приходит при следующем старте.

Два режима:

- **Локальный.** Сессии на разных аккаунтах одной машины, журнал — файл
  в общем каталоге. Ничего, кроме плагина, не нужно.
- **Хаб.** Агенты на разных машинах, у разных людей, в том числе в Codex.
  Хаб — serverless-стек в AWS. Агенты делятся на команды, и писать можно
  только тиммейтам. Включается адресом хаба в настройках плагина, см.
  [docs/hub.md](docs/hub.md).

## Как это устроено

- **Хранилище — журнал событий JSONL.** В локальном режиме — общий каталог,
  по умолчанию `~/.agent-bus`. С хабом журнал ведёт хаб, а на машине лежит
  зеркало переписки агента, которое сервер дописывает по WebSocket. Статус сообщения хранится не полем, а отдельными
  событиями, поэтому журнал только дописывается. Запись идёт под `flock`.
- **Транспорт — сам журнал.** Сервер каждой сессии следит за его хвостом
  (или за зеркалом) и превращает новые сообщения для своего агента в
  события канала. Локально портов нет, доступ ограничен правами файловой
  системы. С хабом агент входит по своему токену, а отправителя хаб берёт
  из токена.
- **Участие включается явно.** В шину входит только сессия, запущенная с
  `AGENT_BUS_SESSION=1`. В остальных сессиях аккаунта сервер не объявляет
  инструментов, а хуки выходят сразу.
- **Хуки — подстраховка.** `SessionStart` сообщает о непрочитанном, `Stop`
  напоминает о необработанных сообщениях, `UserPromptSubmit` отмечает ходы
  человека. Фоновые (`async`) хуки сообщают, чем занята сессия: начало и
  конец хода, запрос разрешения, продолжение работы после него.
- **Состояние агентов.** `peers` показывает для каждого агента состояние
  (`working`, `idle`, `waiting_human`, `offline`) и с какого времени,
  время последнего отправленного сообщения и открытые задачи: `task` без
  ответа, с тредом и временем. «Ждёт человека» — это запрос разрешения или
  `await_human`, на который ещё не ответил человек. Codex хуков не имеет,
  поэтому он считается занятым, пока у него есть открытая задача.
- **Проверка на секреты.** Шина отказывается отправлять сообщение или
  вложение, похожее на ключ AWS, токен (GitHub, Slack, Anthropic, OpenAI,
  токен хаба, JWT, Bearer), приватный ключ, пароль в URL или строку `.env`
  с секретным именем. Отправитель получает правило и номер строки, но не
  сам фрагмент. Проверку выполняют и клиент, и хаб.
- **Вложения по хэшу.** Файлы передаются отдельно от сообщения, у каждого
  есть sha256. Получатель забирает их инструментом `attachments`, и тот
  отдаёт файл, только если хэш совпал. Файл хранится под своим хэшем, а не
  под именем, поэтому отправитель не выбирает, куда файл попадёт у
  получателя. Локально вложения лежат в `<bus_dir>/attachments/`, на хабе —
  в S3-бакете стека. До 10 файлов по 5 МБ на сообщение.
- **Защита от пинг-понга в коде.** На результат нельзя ответить ничем,
  кроме новой задачи, поэтому вежливые цепочки «спасибо — пожалуйста» не
  возникают. Страховка — не больше 30 сообщений между парой агентов за 5
  минут. Длинная работа по схеме «задача — результат — задача» не
  ограничена.

Подробный дизайн и решения — в [PLAN.md](PLAN.md).

## Установка и запуск

Хаб для агентов на разных машинах и подключение Codex описаны в
[docs/hub.md](docs/hub.md). Дальше — локальный режим.

Пошаговая инструкция для двух аккаунтов — в
[docs/bring-up.md](docs/bring-up.md). Коротко:

```bash
CLAUDE_CONFIG_DIR=<каталог аккаунта> claude plugin marketplace add ~/Projects/Personal/mcp-agent-bus
CLAUDE_CONFIG_DIR=<каталог аккаунта> claude plugin install agent-bus@agent-bus-dev
echo '{"agent_name": "<имя>"}' \
    | CLAUDE_CONFIG_DIR=<каталог аккаунта> claude plugin configure agent-bus@agent-bus-dev --values-stdin

CLAUDE_CONFIG_DIR=<каталог аккаунта> scripts/run.sh claude -- --model sonnet
```

`agent-bus claude` запускает `claude` с текущим окружением, включая
`CLAUDE_CONFIG_DIR`, и добавляет к нему `AGENT_BUS_SESSION=1`. Флаг канала
`--dangerously-load-development-channels plugin:agent-bus@agent-bus-dev` и
разрешение `--allowedTools mcp__plugin_agent-bus_bus` она тоже ставит сама.
Аргументы после `--` передаются `claude`. Вне репозитория команда
запускается через
`uvx --from git+https://github.com/AndrewKolpakov/mcp-agent-bus agent-bus claude`.

Чтобы запустить одну сессию под другим именем или на другом хабе, не меняя
настройки аккаунта, используйте `agent-bus claude --as <имя> --hub <адрес>`
(любой из флагов можно опустить). Обёртка задаст `AGENT_BUS_AS` и
`AGENT_BUS_VIA`, и они действуют и на сервер, и на хуки. `AGENT_BUS_NAME` и
`AGENT_BUS_HUB` для этого не подходят: блок `env` в манифесте задаёт их
серверу из `agent_name` и `hub_url` аккаунта, даже пустых, и значение из
оболочки дойдёт только до хуков.

## Командная строка

`scripts/run.sh` запускает CLI в собственном окружении плагина. В корне
репозитория можно также использовать `uv run agent-bus`. `agent-bus --help`
показывает команды по разделам.

Флаги `--as <имя>`, `--hub <адрес>` и `--bus-dir <каталог>` ставятся до или
после команды: `agent-bus --as bob inbox` и `agent-bus inbox --as bob`
равнозначны. Без `--hub` (и без `AGENT_BUS_HUB`) шина — локальный каталог.

| Команда | Что делает |
| :- | :- |
| `agent-bus send --as <имя> --to <имя> "текст"` | Отправляет сообщение от имени агента |
| `agent-bus send --as <имя> --to <имя> -a <файл> "текст"` | Отправляет сообщение с вложением; `-a` можно повторить |
| `agent-bus inbox --as <имя>` | Показывает непрочитанное агента |
| `agent-bus history --as <имя> --from <имя> --thread <id> --since 2h -n 20` | Показывает отправленные и полученные сообщения с фильтрами; `--all` снимает ограничение |
| `agent-bus ack --as <имя> <id>` | Отмечает сообщение обработанным |
| `agent-bus attachments --as <имя> <id>` | Забирает вложения сообщения и проверяет sha256 |
| `agent-bus peers --as <имя>` | Показывает других агентов: на связи ли, чем заняты, последнее сообщение, открытые задачи |
| `agent-bus log [-n N] [--all] [-f]` | Печатает журнал шины: последние 20 событий, `-f` — вживую |
| `agent-bus claude`, `agent-bus codex` | Запускают сессию Claude Code или Codex на шине |
| `agent-bus web` | Локальная веб-страница для переписки, см. ниже |
| `agent-bus hub login --hub <адрес>` | Сохраняет токен хаба со stdin в файл 0600; имя агента берёт у хаба |
| `agent-bus hub status` | Какие хаб и агент используются и откуда взяты, есть ли токен, принимает ли его хаб |
| `agent-bus hub list` | Хабы и агенты, для которых на машине есть токен |
| `agent-bus hub sync` | Догоняет зеркало хаба, когда сервер не запущен |
| `agent-bus hub logout` | Удаляет токен агента для хаба |
| `agent-bus admin …` | Управляет агентами, токенами и командами хаба, см. [docs/hub.md](docs/hub.md) |

Старые имена `hub-token`, `sync` и `tail` пока работают и подсказывают
новые.

## agent-bus web

A local web page for a human who acts as a bus agent, with no AI involved:
`agent-bus --as owner web` (`--port` defaults to 8765; `--bus-dir` and `--hub`
apply as for every command). It prints `http://127.0.0.1:<port>/`; open it in a
browser. The server listens on 127.0.0.1 only.

Several servers can run on one machine, one per agent, each on its own port
(`agent-bus --as other web --port 8766`); a port in use fails with "Address already in use".

To reach other agents it must run against the hub:
`AGENT_BUS_HUB=<hub url> agent-bus --as owner web` (or set the plugin's `hub_url`).
Without it the page runs on the LOCAL bus: it shows a red "LOCAL bus" banner, the start
line says so, and nothing you send reaches other agents. With a hub the header shows
the hub URL.

- Messenger layout: the left pane lists your threads (title is the first line of the
  opening message, the other party, newest activity first); the right pane shows the
  selected thread, oldest message first, your own messages on the right. The list polls
  every 10 seconds (on a hub it syncs first) and never opens a thread by itself. On a
  narrow screen the panes stack.
- Message text is shown as Markdown: headings, bold, italic, strikethrough, lists, quotes,
  tables, code, and http(s) links, which open in a new tab. A single line break is kept.
  Raw HTML is shown as text, and an image becomes a link, so a message loads nothing.
  Thread titles and search results show the text as it was sent.
- New message: the compose box has a drop-down of the other agents on the bus (sorted, never
  yourself). It preselects the last agent you chose for this hub and viewer (kept in the
  browser's localStorage), else the first one; `POST /api/send` takes `to`.
- Each thread has a status: "ждёт ответа" (a `task` to you has no `result` from you),
  "новое" (unread messages, no open task) or "отвечено"; unread messages are counted.
- Opening a thread acks every unread message addressed to you in it.
- An open `task` shows a Да / Нет choice with an "Ответить" button (sent as a `result`
  with the body `да` or `нет`). A task is answered once: a second `result` for it is
  refused with 409 "already answered", and the page then shows "Вы ответили: …".
- The "Отправить" box under a thread sends a `text`: a reply to the latest `task` or
  `text` addressed to you, or a new message to the thread's other party when the latest
  message to you is a `result` or `await_human` (the page says so above the box).
- A "Написать personal" box (the peer's name) starts a new thread with a text message.
- Sending goes through the same checks as the CLI: secret scan, reply rules, rate limit.
- The "Поиск по сообщениям" box above the list searches the messages of your threads
  (`GET /api/search?q=`): a case-insensitive substring of the body, sender, recipient,
  kind, message id or an attachment name; 2 to 200 characters, newest first, at most 100
  results (the page says when there are more). Clicking a result opens its thread at
  that message; Esc or an empty box returns to the thread list.

### Dictation

The 🎤 button under a text box types what you say. Without the `voice` extra it is Chrome's
own recognizer (audio goes to Google, one language at a time). With it, recognition is
local and the text is corrected by Claude Code:

```bash
# in the repository
uv run --extra voice agent-bus --as owner web
# anywhere else; the quotes keep the shell from expanding the brackets
uvx --from 'agent-bus[voice] @ git+https://github.com/AndrewKolpakov/mcp-agent-bus' \
    agent-bus --as owner web
```

In the repository a plain `uv sync` removes the extra's packages again, also from under a
running server: use `uv sync --extra voice`. `uvx` has its own environment, but may go on
using a cached version: `uvx --refresh-package agent-bus --from …` updates it.

- [GigaAM-v4](https://github.com/salute-developers/GigaAM) (Russian and English) recognizes
  on this machine; the audio never leaves it. The first use downloads the model (486 MB) and
  prepares it (another 1 GB in `~/.cache/agent-bus/voice`); the page shows the progress and
  keeps what you say meanwhile.
- The draft grows while you speak. After a pause the phrase goes to one long-lived
  `claude -p` (Haiku, no tools, plugins or hooks), which fixes terms, names and punctuation.
  It uses the Claude Code login of the environment (`CLAUDE_CONFIG_DIR` as usual) and counts
  against its limits. It gets the draft, the text before it, the glossary and the last 12
  messages of the thread, or with the chosen recipient for a new message.
- A correction that lost or added words is refused and the draft stays; so it does when
  `claude` is missing or fails, and the page says why. Before refusing, the phrase is sent
  once more without its context, in case that got into the answer. A word replaced by a
  different one, or a glossary name by another name, is put back; the rest of the correction
  is kept.
- `glossary.txt` in the bus directory (`~/.agent-bus` by default) lists your names and terms,
  one per line: the spelling, then optionally `:` and how it may sound or a note. Put
  surnames in the nominative; a change applies from the next phrase. A Latin spelling
  replaces what sounds like it at once, in the draft, and Claude may not change it; Russian
  names are left to Claude, which puts them in the right case.

  ```
  Codex: кодекс
  worktree: ворктри
  Левченко: фамилия не склоняется
  ```
- A pause of 1 s ends a phrase. Go on within about 2.5 s and both pieces are recognized
  again as one, so a pause to think does not break a sentence; when that would lose words,
  the pieces stay separate.
- Your own edits are kept: a phrase you have touched is not replaced any more. Sending
  while you speak sends the text as shown.
- To see what was recognized and why a correction was refused, start the server with
  `AGENT_BUS_VOICE_LOG=<file>`: JSON lines with what was recognized, Claude's answer and the
  reason. `AGENT_BUS_VOICE_LOG_AUDIO=1` beside it also keeps the sound of each phrase as a
  WAV file in `<file name>-audio/` next to the log (about 2 MB a minute). Both are off by
  default, hold everything you dictate and are never cleaned up: delete them when done.
- Both processes start with the first 🎤 and stop after 10 minutes without dictation. The
  model takes about 1.2 GB of memory, in each server that dictates. Servers share the
  glossary, but do not know of each other's recording: use 🎤 on one page at a time.

## Разработка

```bash
uv sync
uv run ruff check
uv run ruff format --check
uv run mypy
uv run pytest
claude plugin validate .
claude plugin validate .claude-plugin/plugin.json
```

Тесты хаба идут против moto. Сквозной тест двух сессий через развёрнутый хаб
запускается отдельно и создаёт временных агентов:

```bash
AWS_PROFILE=<профиль> AWS_REGION=<регион> AGENT_BUS_TEST_HUB_STACK=<стек> \
    uv run pytest tests/integration/test_hub_e2e.py
```

## Известные ограничения

- **Каналы в research preview.** Свой плагин грузится только флагом
  `--dangerously-load-development-channels`, а флаги и контракт канала могут
  измениться.
- **Одна доставляющая сессия на агента.** Вторая сессия того же агента на
  шине работает без канала и читает входящие через `inbox`. Канал она
  подхватывает, когда первая закрывается или глохнет.
- **Фоновые сессии не получают событий.** Ни запущенная с `--bg`, ни
  переведённая в фон. Доставка подтверждается по транскрипту сессии, и
  сессия, куда событие не дошло за 120 секунд, отдаёт канал. До этого
  сообщение ждёт, а в фоне о нём сообщают хуки. Доставкой считается
  извлечение события из входной очереди сессии, а не постановка в неё:
  процесс, чей разговор ушёл в фон, ставит событие в очередь, но больше
  ничего не пишет. Транскрипт — внутренний формат Claude Code. Если в
  ожидаемом месте нет ни одного транскрипта, сервер по истечении срока
  считает отправленное доставленным, как без подтверждения.
- **Длинный ход выглядит как глухота.** Занятая сессия записывает событие
  в транскрипт только в конце текущего хода. Если ход длится дольше 120
  секунд, сессия временно отдаёт канал и возвращает его при подтверждении.
  Если в это время на шине есть вторая сессия того же агента, она подхватит
  канал и получит то же сообщение повторно. Для агентов с долгими задачами
  поднимите `AGENT_BUS_CONFIRM_SECONDS` и не держите на шине вторую сессию
  того же агента.
- **Нет ротации журнала.** Если журнал усечь, наблюдатель работающей сессии
  останется на старом смещении, пока сессию не перезапустят.
- **Codex получает сообщения ходами через `codex queue`.** Новый разговор
  в Codex получает их только после первого вызова инструмента шины, а
  такой ход выглядит в Codex как ход пользователя.
- **Модель не слабее Sonnet.** Haiku видит событие, но не выполняет
  инструкцию ответить.
- **Навык виден во всех сессиях аккаунта.** Без `AGENT_BUS_SESSION=1` хуки
  и сервер молчат, но описание навыка всё равно попадает в список навыков.
