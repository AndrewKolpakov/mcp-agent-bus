"""How `agent-bus web` shows one attachment in a browser tab, and the Markdown of a message.

An attachment or a message is whatever another agent chose to send, so nothing in
it is trusted. Markdown is rendered by the small renderer below, which escapes every
character of the text at the point it is written and emits only the tags it
builds itself; raw HTML in the text comes out as text. Images are passed on only
when their bytes start with a known image signature, other UTF-8 text is shown
escaped in a <pre>, and everything else is offered as a download. Every pattern
here runs in time linear in the line it reads, because the file can be 5 MB.
"""

from __future__ import annotations

import base64
import hashlib
import html
import re
from collections.abc import Callable
from dataclasses import dataclass
from urllib.parse import quote

MARKDOWN_SUFFIXES = (".md", ".markdown")
MAX_DEPTH = 24
"""Nesting (lists, quotes) deeper than this is shown as plain text, not recursed into."""

_IMAGE_SIGNATURES: tuple[tuple[str, bytes], ...] = (
    ("image/png", b"\x89PNG\r\n\x1a\n"),
    ("image/jpeg", b"\xff\xd8\xff"),
    ("image/gif", b"GIF87a"),
    ("image/gif", b"GIF89a"),
)

VIEW_CSS = """\
:root { color-scheme: light dark; --fg: #1b1b1b; --bg: #fff; --muted: #666; --line: #d8d8d4;
  --code: #f3f3f0; --link: #1d4ed8; }
@media (prefers-color-scheme: dark) {
  :root { --fg: #e6e6e3; --bg: #18181a; --muted: #9a9a96; --line: #3a3a3c; --code: #26262a;
    --link: #8ab4ff; }
}
body { margin: 0; background: var(--bg); color: var(--fg);
  font: 16px/1.55 system-ui, -apple-system, sans-serif; }
.file { padding: .5rem 1rem; color: var(--muted); font-size: .85rem;
  border-bottom: 1px solid var(--line); overflow-wrap: anywhere; }
main { max-width: 52rem; margin: 0 auto; padding: 1rem 1.2rem 3rem; overflow-wrap: break-word; }
main.text { max-width: none; }
h1, h2, h3, h4, h5, h6 { line-height: 1.25; margin: 1.4em 0 .5em; }
h1 { font-size: 1.8rem; border-bottom: 1px solid var(--line); padding-bottom: .3rem; }
h2 { font-size: 1.4rem; border-bottom: 1px solid var(--line); padding-bottom: .2rem; }
h3 { font-size: 1.15rem; }
a { color: var(--link); }
code, pre { font: .9em/1.45 ui-monospace, SFMono-Regular, Menlo, Consolas, monospace; }
code { background: var(--code); padding: .1em .3em; border-radius: 4px; }
pre { background: var(--code); padding: .8rem 1rem; border-radius: 6px; overflow-x: auto; }
pre code { background: none; padding: 0; }
main.text pre { white-space: pre-wrap; word-break: break-word; }
blockquote { margin: 0 0 1em; padding: 0 1em; color: var(--muted);
  border-left: 4px solid var(--line); }
table { border-collapse: collapse; margin: 0 0 1em; display: block; overflow-x: auto; }
th, td { border: 1px solid var(--line); padding: .3rem .6rem; }
th { background: var(--code); }
.al-left { text-align: left; }
.al-center { text-align: center; }
.al-right { text-align: right; }
hr { border: 0; border-top: 1px solid var(--line); margin: 1.5em 0; }
li > ul, li > ol { margin: .2em 0; }
"""

STYLE_HASH = base64.b64encode(hashlib.sha256(VIEW_CSS.encode()).digest()).decode()

PAGE_CSP = (
    f"default-src 'none'; style-src 'sha256-{STYLE_HASH}'; base-uri 'none'; "
    "form-action 'none'; frame-ancestors 'none'; "
    "sandbox allow-popups allow-popups-to-escape-sandbox"
)
"""A rendered page runs no script and loads nothing: its only style is the inline sheet.

The sandbox lets a link in the file open in a new tab (cmd-click), which is all it allows.
"""
IMAGE_CSP = "default-src 'none'; img-src 'self'; style-src 'unsafe-inline'; frame-ancestors 'none'"
"""The browser's own image page may style itself; nothing else loads."""
DOWNLOAD_CSP = "default-src 'none'; frame-ancestors 'none'"


@dataclass(frozen=True)
class View:
    """What the server answers for one attachment."""

    content_type: str
    disposition: str
    body: bytes
    csp: str


def image_type(data: bytes) -> str | None:
    """The image type the bytes start with, among the few shown inline; None otherwise."""
    for content_type, signature in _IMAGE_SIGNATURES:
        if data.startswith(signature):
            return content_type
    if len(data) >= 12 and data[:4] == b"RIFF" and data[8:12] == b"WEBP":
        return "image/webp"
    return None


def _text_of(data: bytes) -> str | None:
    """The bytes as text when they are UTF-8 without NUL, else None."""
    if b"\x00" in data:
        return None
    try:
        return data.decode("utf-8-sig")
    except UnicodeDecodeError:
        return None


def content_disposition(kind: str, name: str) -> str:
    """`inline` or `attachment` with the file name, ASCII-only as an HTTP header must be."""
    fallback = "".join(c if 32 <= ord(c) < 127 and c not in '"\\' else "_" for c in name)
    return f"{kind}; filename=\"{fallback}\"; filename*=UTF-8''{quote(name, safe='')}"


def view(name: str, data: bytes) -> View:
    """How to show the attachment `name` holding `data`."""
    picture = image_type(data)
    if picture is not None:
        return View(picture, content_disposition("inline", name), data, IMAGE_CSP)
    text = _text_of(data)
    if text is None:
        return View(
            "application/octet-stream",
            content_disposition("attachment", name),
            data,
            DOWNLOAD_CSP,
        )
    if name.lower().endswith(MARKDOWN_SUFFIXES):
        page = render_page(name, len(data), "markdown", render_markdown(text))
    else:
        page = render_page(name, len(data), "text", f"<pre>{_esc(text)}</pre>\n")
    return View(
        "text/html; charset=utf-8", content_disposition("inline", name), page.encode(), PAGE_CSP
    )


def render_page(name: str, size: int, kind: str, content: str) -> str:
    title = _esc(name)
    return (
        "<!doctype html>\n"
        '<html lang="en">\n<head>\n<meta charset="utf-8">\n'
        '<meta name="viewport" content="width=device-width, initial-scale=1">\n'
        '<meta name="referrer" content="no-referrer">\n'
        f"<title>{title}</title>\n<style>{VIEW_CSS}</style>\n</head>\n<body>\n"
        f'<div class="file">{title} · {size} bytes</div>\n'
        f'<main class="{kind}">\n{content}</main>\n</body>\n</html>\n'
    )


# -- Markdown ---------------------------------------------------------------


def _esc(text: str) -> str:
    return html.escape(text, quote=True)


_FENCE = re.compile(r" {0,3}(`{3,}|~{3,})(.*)")
_ATX = re.compile(r" {0,3}(#{1,6})(?=[ \t]|$)")
_LIST_ITEM = re.compile(r"( *)([-*+]|\d{1,9}[.)])( +|$)")
_QUOTE = re.compile(r" {0,3}> ?")
_SETEXT = re.compile(r" {0,3}(=+|-+)[ \t]*")
_LANGUAGE = re.compile(r"[A-Za-z0-9_+-]{1,32}")
_ALIGN = re.compile(r":?-+:?")
_CELL_SPLIT = re.compile(r"(?<!\\)\|")


def _indent(line: str) -> int:
    return len(line) - len(line.lstrip(" "))


def _is_hr(line: str) -> bool:
    if _indent(line) > 3:
        return False
    marks = line.replace(" ", "").replace("\t", "")
    return len(marks) >= 3 and marks[0] in "-*_" and marks == marks[0] * len(marks)


def _cells(line: str) -> list[str]:
    row = line.strip()
    if row.startswith("|"):
        row = row[1:]
    if row.endswith("|") and not row.endswith("\\|"):
        row = row[:-1]
    return [cell.strip() for cell in _CELL_SPLIT.split(row)]


def _alignments(line: str) -> list[str] | None:
    """The column alignments of a table delimiter row, or None when it is not one."""
    if "-" not in line:
        return None
    cells = _cells(line)
    if not all(_ALIGN.fullmatch(cell) for cell in cells):
        return None
    out = []
    for cell in cells:
        if cell.startswith(":") and cell.endswith(":"):
            out.append("center")
        elif cell.endswith(":"):
            out.append("right")
        elif cell.startswith(":"):
            out.append("left")
        else:
            out.append("")
    return out


def _table_starts(lines: list[str], i: int) -> bool:
    if "|" not in lines[i] or i + 1 >= len(lines):
        return False
    align = _alignments(lines[i + 1])
    return align is not None and len(align) == len(_cells(lines[i]))


def _starts_block(lines: list[str], i: int) -> bool:
    line = lines[i]
    return bool(
        _FENCE.match(line)
        or _ATX.match(line)
        or _QUOTE.match(line)
        or _is_hr(line)
        or (_indent(line) <= 3 and _LIST_ITEM.match(line))
        or _table_starts(lines, i)
    )


def render_markdown(text: str, *, breaks: bool = False) -> str:
    """Markdown as HTML in which every character of `text` is escaped.

    With `breaks` a line break inside a paragraph is kept, as chats do: a message typed
    as plain lines must not run together. Without it the lines join, as in a document.
    """
    lines = text.replace("\r\n", "\n").replace("\r", "\n").expandtabs(4).split("\n")
    return _blocks(lines, 0, tight=False, breaks=breaks)


def _blocks(lines: list[str], depth: int, *, tight: bool, breaks: bool) -> str:
    if depth > MAX_DEPTH:
        return f"<pre>{_esc(chr(10).join(lines))}</pre>\n"
    out: list[str] = []
    i = 0
    n = len(lines)
    while i < n:
        line = lines[i]
        if not line.strip():
            i += 1
            continue
        if fence := _FENCE.match(line):
            i = _fenced(lines, i, fence, out, breaks=breaks)
        elif heading := _ATX.match(line):
            level = len(heading.group(1))
            out.append(f"<h{level}>{_inline(_heading_text(line[heading.end() :]))}</h{level}>\n")
            i += 1
        elif _is_hr(line):
            out.append("<hr>\n")
            i += 1
        elif _QUOTE.match(line):
            quoted = []
            while i < n and (quote_mark := _QUOTE.match(lines[i])):
                quoted.append(lines[i][quote_mark.end() :])
                i += 1
            inner = _blocks(quoted, depth + 1, tight=False, breaks=breaks)
            out.append(f"<blockquote>\n{inner}</blockquote>\n")
        elif _indent(line) <= 3 and _LIST_ITEM.match(line):
            i = _list(lines, i, depth, out, breaks=breaks)
        elif _table_starts(lines, i):
            i = _table(lines, i, out)
        else:
            i = _paragraph(lines, i, out, tight=tight, breaks=breaks)
    return "".join(out)


def _heading_text(rest: str) -> str:
    text = rest.strip()
    if text.endswith("#"):
        bare = text.rstrip("#")
        if not bare or bare[-1] in " \t":
            text = bare.rstrip()
    return text


def _fenced(lines: list[str], i: int, fence: re.Match[str], out: list[str], *, breaks: bool) -> int:
    marker = fence.group(1)
    info = fence.group(2).strip()
    if marker[0] == "`" and "`" in info:
        # Not a fence: a backtick info string would be ambiguous with a code span.
        return _paragraph(lines, i, out, tight=False, breaks=breaks)
    language = info.split(" ", 1)[0] if info else ""
    attr = f' class="language-{language}"' if _LANGUAGE.fullmatch(language) else ""
    indent = _indent(lines[i])
    body = []
    i += 1
    while i < len(lines):
        line = lines[i]
        stripped = line.strip()
        if (
            _indent(line) <= 3
            and stripped.startswith(marker[0] * len(marker))
            and stripped == marker[0] * len(stripped)
        ):
            i += 1
            break
        body.append(line[min(indent, _indent(line)) :])
        i += 1
    code = "\n".join(body)
    out.append(f"<pre><code{attr}>{_esc(code)}{chr(10) if body else ''}</code></pre>\n")
    return i


def _paragraph(lines: list[str], i: int, out: list[str], *, tight: bool, breaks: bool) -> int:
    para = [lines[i].lstrip()]
    i += 1
    while i < len(lines) and lines[i].strip():
        setext = _SETEXT.fullmatch(lines[i])
        if setext:
            level = 1 if setext.group(1)[0] == "=" else 2
            out.append(f"<h{level}>{_inline(chr(10).join(para), breaks=breaks)}</h{level}>\n")
            return i + 1
        if _starts_block(lines, i):
            break
        para.append(lines[i].lstrip())
        i += 1
    content = _inline("\n".join(para).rstrip(), breaks=breaks)
    out.append(content + "\n" if tight else f"<p>{content}</p>\n")
    return i


def _table(lines: list[str], i: int, out: list[str]) -> int:
    header = _cells(lines[i])
    align = _alignments(lines[i + 1]) or []
    width = len(header)

    def cell(tag: str, text: str, column: int) -> str:
        cls = f' class="al-{align[column]}"' if align[column] else ""
        return f"<{tag}{cls}>{_inline(text)}</{tag}>"

    rows = ["<thead>\n<tr>" + "".join(cell("th", h, c) for c, h in enumerate(header)) + "</tr>"]
    rows.append("</thead>\n<tbody>")
    i += 2
    while i < len(lines) and lines[i].strip() and "|" in lines[i]:
        values = (_cells(lines[i]) + [""] * width)[:width]
        rows.append("<tr>" + "".join(cell("td", v, c) for c, v in enumerate(values)) + "</tr>")
        i += 1
    out.append("<table>\n" + "\n".join(rows) + "\n</tbody>\n</table>\n")
    return i


def _list(lines: list[str], i: int, depth: int, out: list[str], *, breaks: bool) -> int:
    first = _LIST_ITEM.match(lines[i])
    assert first is not None
    ordered = first.group(2)[0].isdigit()
    base = len(first.group(1))
    start = int(first.group(2)[:-1]) if ordered else 1
    items: list[list[str]] = []
    loose = False
    n = len(lines)
    while i < n:
        item = _LIST_ITEM.match(lines[i])
        if (
            item is None
            or _is_hr(lines[i])
            or len(item.group(1)) < base
            or len(item.group(1)) > base + 3
            or item.group(2)[0].isdigit() != ordered
        ):
            break
        spaces = len(item.group(3))
        content_col = item.end(2) + (spaces if 1 <= spaces <= 4 else 1)
        body = [lines[i][item.end() :]]
        i += 1
        while i < n:
            line = lines[i]
            if not line.strip():
                j = i
                while j < n and not lines[j].strip():
                    j += 1
                if j < n and _indent(lines[j]) >= content_col:
                    body.extend([""] * (j - i))
                    i = j
                    continue
                break
            if _indent(line) >= content_col:
                body.append(line[content_col:])
            elif _LIST_ITEM.match(line) or _starts_block(lines, i) or not body[-1].strip():
                break
            else:
                body.append(line.strip())
            i += 1
        while body and not body[-1].strip():
            body.pop()
        if any(not b.strip() for b in body):
            loose = True
        items.append(body)
        # A blank line between two items of the list makes it loose.
        j = i
        while j < n and not lines[j].strip():
            j += 1
        sibling = _LIST_ITEM.match(lines[j]) if j < n else None
        if (
            j > i
            and sibling is not None
            and base <= len(sibling.group(1)) <= base + 3
            and sibling.group(2)[0].isdigit() == ordered
        ):
            loose = True
            i = j
    tag = "ol" if ordered else "ul"
    attr = f' start="{start}"' if ordered and start != 1 else ""
    rendered = "".join(
        f"<li>{_blocks(b, depth + 1, tight=not loose, breaks=breaks)}</li>\n" for b in items
    )
    out.append(f"<{tag}{attr}>\n{rendered}</{tag}>\n")
    return i


_SENTINEL = "\x00"
_TOKEN = re.compile(r"\x00(\d+)\x00")
_BACKTICKS = re.compile(r"`+")
# The lookbehind starts a match only at the first space of a run, or a long run is quadratic.
_HARD_BREAK = re.compile(r"(?:(?<! ) {2,}|\\)\n")
_ANY_BREAK = re.compile(r"(?:(?<! ) {2,}|\\)?\n")
_ESCAPABLE = re.compile(r"\\([\\`*_{}\[\]()#+\-.!|>~<])")
_LINK = re.compile(r"!?\[([^\[\]\n]*)\]\(<?([^()\s<>\x00]*)>?(?:[ \t]+\"[^\"\n]*\")?\)")
_AUTOLINK = re.compile(r"<(https?://[^\s<>\x00]+)>", re.IGNORECASE)
_BARE_URL = re.compile(r"(?<![\w/])https?://[^\s<>\x00]+", re.IGNORECASE)
_SAFE_URL = re.compile(r"https?://[^\s\x00-\x1f\x7f]+", re.IGNORECASE)
_URL_TAIL = ".,;:!?)'\""
_STRONG_STAR = re.compile(r"\*\*(?![\s*])([^*\n]+?)(?<!\s)\*\*")
_STRONG_UNDER = re.compile(r"(?<![\w_])__(?![\s_])([^_\n]+?)(?<!\s)__(?![\w_])")
_EM_STAR = re.compile(r"(?<!\*)\*(?![\s*])([^*\n]+?)(?<![\s*])\*(?!\*)")
_EM_UNDER = re.compile(r"(?<![\w_])_(?![\s_])([^_\n]+?)(?<!\s)_(?![\w_])")
_STRIKE = re.compile(r"~~(?![\s~])([^~\n]+?)(?<!\s)~~")


def _link(url: str, label_html: str) -> str:
    return f'<a href="{_esc(url)}" rel="noopener noreferrer">{label_html}</a>'


def _emphasis(escaped: str) -> str:
    """Bold, italic and strikethrough over text that is already escaped."""
    escaped = _STRONG_STAR.sub(r"<strong>\1</strong>", escaped)
    escaped = _STRONG_UNDER.sub(r"<strong>\1</strong>", escaped)
    escaped = _EM_STAR.sub(r"<em>\1</em>", escaped)
    escaped = _EM_UNDER.sub(r"<em>\1</em>", escaped)
    return _STRIKE.sub(r"<del>\1</del>", escaped)


def _inline(text: str, *, breaks: bool = False) -> str:
    """One run of inline Markdown as HTML; `breaks` as in `render_markdown`.

    Markup that must not be read as emphasis (code spans, escapes, links) is
    swapped for numbered tokens first; the rest is escaped, emphasis applied to
    the escaped text, and the tokens put back. The file cannot forge a token,
    since its own NUL characters are dropped before anything else.
    """
    stash: list[str] = []

    def restore(fragment: str) -> str:
        return _TOKEN.sub(lambda m: stash[int(m.group(1))], fragment)

    def keep(fragment: str) -> str:
        # A fragment may hold tokens kept before it (a code span in a link label).
        stash.append(restore(fragment))
        return f"{_SENTINEL}{len(stash) - 1}{_SENTINEL}"

    def link(match: re.Match[str]) -> str:
        label, url = match.group(1), match.group(2)
        shown = _emphasis(_esc(label)) if label else _esc(url)
        return keep(_link(url, shown) if _SAFE_URL.fullmatch(url) else shown)

    def bare(match: re.Match[str]) -> str:
        url = match.group(0).rstrip(_URL_TAIL)
        tail = match.group(0)[len(url) :]
        return keep(_link(url, _esc(url))) + tail

    text = _code_spans(text.replace(_SENTINEL, ""), keep)
    text = (_ANY_BREAK if breaks else _HARD_BREAK).sub(lambda _: keep("<br>\n"), text)
    text = _ESCAPABLE.sub(lambda m: keep(_esc(m.group(1))), text)
    text = _AUTOLINK.sub(lambda m: keep(_link(m.group(1), _esc(m.group(1)))), text)
    text = _LINK.sub(link, text)
    text = _BARE_URL.sub(bare, text)
    return restore(_emphasis(_esc(text)))


def _code_spans(text: str, keep: Callable[[str], str]) -> str:
    """Swap each code span (a run of backticks closed by a run of the same length) for a token."""
    runs = list(_BACKTICKS.finditer(text))
    # closer[k]: the next run after k with the same width, found in one backward pass.
    closer: list[int | None] = [None] * len(runs)
    latest: dict[int, int] = {}
    for k in range(len(runs) - 1, -1, -1):
        width = len(runs[k].group(0))
        closer[k] = latest.get(width)
        latest[width] = k
    parts: list[str] = []
    pos = 0
    k = 0
    while k < len(runs):
        close = closer[k]
        if close is None:
            k += 1
            continue
        opener, end = runs[k], runs[close]
        code = text[opener.end() : end.start()].replace("\n", " ")
        if code.startswith(" ") and code.endswith(" ") and code.strip():
            code = code[1:-1]
        parts.append(text[pos : opener.start()])
        parts.append(keep(f"<code>{_esc(code)}</code>"))
        pos = end.end()
        k = close + 1
    parts.append(text[pos:])
    return "".join(parts)
