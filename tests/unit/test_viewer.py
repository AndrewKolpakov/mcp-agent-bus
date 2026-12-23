from __future__ import annotations

import re
import time

import pytest

from agent_bus import viewer
from agent_bus.viewer import content_disposition, render_markdown, view


def md(text: str) -> str:
    return render_markdown(text)


# -- blocks -----------------------------------------------------------------


def test_atx_headings_of_every_level_and_closing_hashes() -> None:
    out = md("# One\n## Two ##\n###### Six\n####### seven\n#tag")
    assert "<h1>One</h1>" in out
    assert "<h2>Two</h2>" in out
    assert "<h6>Six</h6>" in out
    assert "<p>####### seven\n#tag</p>" in out


def test_setext_headings() -> None:
    assert md("Title\n=====") == "<h1>Title</h1>\n"
    assert md("Sub\n---") == "<h2>Sub</h2>\n"


def test_paragraphs_split_on_blank_lines_and_hard_breaks() -> None:
    assert md("a\nb\n\nc") == "<p>a\nb</p>\n<p>c</p>\n"
    assert md("one  \ntwo\\\nthree") == "<p>one<br>\ntwo<br>\nthree</p>\n"


def test_breaks_keeps_every_line_break_of_a_paragraph_and_nothing_else() -> None:
    def chat(text: str) -> str:
        return render_markdown(text, breaks=True)

    assert chat("a\nb \nc  \nd\\\ne\n\nf") == ("<p>a<br>\nb <br>\nc<br>\nd<br>\ne</p>\n<p>f</p>\n")
    assert chat("- one\n  more\n- two") == (
        "<ul>\n<li>one<br>\nmore\n</li>\n<li>two\n</li>\n</ul>\n"
    )
    assert chat("> a\n> b") == "<blockquote>\n<p>a<br>\nb</p>\n</blockquote>\n"
    # code keeps its own newlines; blocks get no break between them
    assert chat("```\na\nb\n```") == "<pre><code>a\nb\n</code></pre>\n"
    assert "<br>" not in chat("# h\ntext\n- a\n- b\n\n| a |\n|---|\n| 1 |")


def test_emphasis_bold_strike_and_intraword_underscores() -> None:
    out = md("**b** __s__ *i* _e_ ~~d~~ ***bi*** snake_case_name 2*3*4")
    assert "<strong>b</strong>" in out
    assert "<strong>s</strong>" in out
    assert "<em>i</em>" in out
    assert "<em>e</em>" in out
    assert "<del>d</del>" in out
    assert "<em><strong>bi</strong></em>" in out
    assert "snake_case_name" in out
    assert "** b**" in md("** b**")


def test_inline_code_keeps_markup_literal_and_escaped() -> None:
    assert md("use `**x** <b>`") == "<p>use <code>**x** &lt;b&gt;</code></p>\n"
    assert md("``a ` b``") == "<p><code>a ` b</code></p>\n"
    assert md("an `unclosed span") == "<p>an `unclosed span</p>\n"


def test_fenced_code_blocks() -> None:
    out = md("```python\nif a < b:\n    print('<x>')\n```\nafter")
    assert out == (
        '<pre><code class="language-python">if a &lt; b:\n'
        "    print(&#x27;&lt;x&gt;&#x27;)\n</code></pre>\n<p>after</p>\n"
    )
    assert md("~~~\n# not a heading\n~~~") == "<pre><code># not a heading\n</code></pre>\n"
    # an unclosed fence runs to the end
    assert md("```\ncode") == "<pre><code>code\n</code></pre>\n"
    # a longer closing fence closes, a shorter one does not
    assert md("````\n```\nx\n`````") == "<pre><code>```\nx\n</code></pre>\n"


def test_fence_language_never_breaks_out_of_its_attribute() -> None:
    out = md('```" onmouseover="alert(1)\nx\n```')
    assert "onmouseover" not in out.split("</code>")[0].split(">", 2)[1]
    assert out.startswith("<pre><code>")
    assert '<code class="language-c++">' in md("```c++\nx\n```")


def test_bullet_and_ordered_lists() -> None:
    assert md("- a\n- b") == "<ul>\n<li>a\n</li>\n<li>b\n</li>\n</ul>\n"
    assert md("* a\n+ b").count("<li>") == 2
    assert md("3. c\n4. d") == '<ol start="3">\n<li>c\n</li>\n<li>d\n</li>\n</ol>\n'
    assert md("1) one").startswith("<ol>\n<li>one")


def test_nested_lists() -> None:
    out = md("- a\n  - b\n    - c\n- d\n\n1. x\n   - y")
    assert out == (
        "<ul>\n<li>a\n<ul>\n<li>b\n<ul>\n<li>c\n</li>\n</ul>\n</li>\n</ul>\n</li>\n"
        "<li>d\n</li>\n</ul>\n"
        "<ol>\n<li>x\n<ul>\n<li>y\n</li>\n</ul>\n</li>\n</ol>\n"
    )


def test_loose_list_wraps_items_in_paragraphs() -> None:
    assert md("- a\n\n- b") == "<ul>\n<li><p>a</p>\n</li>\n<li><p>b</p>\n</li>\n</ul>\n"


def test_list_item_continuation_and_code_inside() -> None:
    out = md("- first line\n  more\n\n  ```\n  code\n  ```\n- next")
    assert "<p>first line\nmore</p>" in out
    assert "<pre><code>code\n</code></pre>" in out
    assert out.count("<li>") == 2


def test_a_list_after_a_paragraph_starts_without_a_blank_line() -> None:
    assert md("Steps:\n- a\n- b") == "<p>Steps:</p>\n<ul>\n<li>a\n</li>\n<li>b\n</li>\n</ul>\n"


def test_tables_with_alignment_and_ragged_rows() -> None:
    out = md("| a | b | c |\n|:--|:-:|--:|\n| 1 | **2** |\n| x \\| y | z | w | extra |")
    assert '<th class="al-left">a</th>' in out
    assert '<th class="al-center">b</th>' in out
    assert '<th class="al-right">c</th>' in out
    assert '<td class="al-center"><strong>2</strong></td>' in out
    assert '<td class="al-right"></td>' in out
    assert '<td class="al-left">x | y</td>' in out
    assert "extra" not in out
    assert "style=" not in out


def test_a_pipe_without_a_delimiter_row_is_not_a_table() -> None:
    assert md("a | b\nc | d") == "<p>a | b\nc | d</p>\n"


def test_blockquote_and_rule() -> None:
    assert md("> **q**\n> - i\n\n---\n* * *") == (
        "<blockquote>\n<p><strong>q</strong></p>\n<ul>\n<li>i\n</li>\n</ul>\n</blockquote>\n"
        "<hr>\n<hr>\n"
    )


def test_crlf_and_tabs() -> None:
    assert md("# a\r\n\r\n-\tb\r\n") == "<h1>a</h1>\n<ul>\n<li>b\n</li>\n</ul>\n"


# -- links ------------------------------------------------------------------


def test_http_and_https_links_only() -> None:
    assert md("[x](https://a.b/c?d=1&e=2)") == (
        '<p><a href="https://a.b/c?d=1&amp;e=2" rel="noopener noreferrer">x</a></p>\n'
    )
    assert 'href="http://a.b"' in md('[x](http://a.b "title")')
    assert 'href="HTTPS://A.B"' in md("[x](HTTPS://A.B)")
    for url in (
        "javascript:alert(1)",
        "JaVaScRiPt:alert",
        "data:text/html,x",
        "vbscript:x",
        "/relative",
        "mailto:a@b.c",
        "//evil.example",
        " javascript:x",
    ):
        out = md(f"[label]({url})")
        assert "<a" not in out, url
        assert "label" in out, url


def test_a_link_url_cannot_break_out_of_href() -> None:
    out = md('[x](https://a.b/"onmouseover="alert(1))')
    assert '"onmouseover' not in out
    for tag in re.findall(r"<a [^>]*>", out):
        assert re.fullmatch(r'<a href="[^"<>]*" rel="noopener noreferrer">', tag), tag
    out = md("<https://a.b/x'y>")
    assert 'href="https://a.b/x&#x27;y"' in out


def test_bare_and_angle_urls_become_links_without_trailing_punctuation() -> None:
    out = md("see https://a.b/c. and (https://d.e/f) or <https://g.h>")
    assert '<a href="https://a.b/c" rel="noopener noreferrer">https://a.b/c</a>.' in out
    assert '<a href="https://d.e/f" rel="noopener noreferrer">https://d.e/f</a>)' in out
    assert '<a href="https://g.h" rel="noopener noreferrer">https://g.h</a>' in out


def test_markdown_images_never_load_anything() -> None:
    out = md("![alt](https://tracker.example/p.png)")
    assert "<img" not in out
    assert '<a href="https://tracker.example/p.png"' in out


def test_link_label_keeps_its_code_and_emphasis() -> None:
    assert md("[`a<b>` **c**](https://x.y)") == (
        '<p><a href="https://x.y" rel="noopener noreferrer">'
        "<code>a&lt;b&gt;</code> <strong>c</strong></a></p>\n"
    )


# -- escaping ---------------------------------------------------------------

INJECTIONS = [
    "<script>alert(1)</script>",
    "<img src=x onerror=alert(1)>",
    "<iframe src=//evil></iframe>",
    '<a href="javascript:alert(1)">x</a>',
    "<svg/onload=alert(1)>",
    "<style>body{display:none}</style>",
    "<!-- comment -->",
]


@pytest.mark.parametrize("payload", INJECTIONS)
@pytest.mark.parametrize(
    "template",
    [
        "{p}",
        "# {p}",
        "- {p}",
        "> {p}",
        "| h |\n|---|\n| {p} |",
        "| {p} |\n|---|\n| x |",
        "**{p}**",
        "[{p}](https://a.b)",
        "```\n{p}\n```",
        "`{p}`",
        "Title {p}\n===",
        "1. a\n   - {p}",
    ],
)
@pytest.mark.parametrize("breaks", [False, True])
def test_raw_html_anywhere_comes_out_as_text(template: str, payload: str, breaks: bool) -> None:
    out = render_markdown(template.format(p=payload), breaks=breaks)
    assert payload not in out
    tags = set(re.findall(r"</?([a-z0-9]+)", out))
    allowed = {"p", "h1", "ul", "ol", "li", "blockquote", "table", "thead", "tbody", "tr"}
    allowed |= {"th", "td", "strong", "em", "code", "pre", "a", "br", "hr", "del"}
    assert tags <= allowed, out
    assert "&lt;" in out


def test_a_nul_in_the_file_cannot_forge_a_placeholder() -> None:
    out = md("`<b>` then \x000\x00 and \x001\x00")
    assert out == "<p><code>&lt;b&gt;</code> then 0 and 1</p>\n"


def test_deep_nesting_stops_recursing() -> None:
    out = md(">" * 5000 + " deep")
    assert out.count("<blockquote>") == viewer.MAX_DEPTH + 1
    assert "&gt;" in out
    nested = "\n".join("  " * level + "- x" for level in range(400))
    assert md(nested).count("<ul>") == viewer.MAX_DEPTH + 1


@pytest.mark.parametrize(
    "text",
    [
        "**a " * 50_000,
        "*a " * 50_000,
        "_a " * 50_000,
        "[" * 100_000,
        "[a](" * 50_000,
        "`" * 100_000,
        "".join("`" * k + "x" for k in range(1, 400)),
        "https://" * 50_000,
        "# " + " " * 200_000 + "x",
        "|" * 100_000 + "\n" + "-|" * 50_000,
        "- " * 50_000,
        "~~a " * 50_000,
        "a" + " " * 200_000 + "b",
    ],
    ids=lambda text: f"{text[:6]!r}x{len(text)}",
)
@pytest.mark.parametrize("breaks", [False, True])
def test_pathological_input_renders_in_linear_time(text: str, breaks: bool) -> None:
    started = time.monotonic()
    render_markdown(text, breaks=breaks)
    assert time.monotonic() - started < 3


# -- dispatch ---------------------------------------------------------------


def test_view_dispatch() -> None:
    assert view("a.md", b"# x").body.decode().count("<h1>x</h1>") == 1
    assert view("A.MARKDOWN", b"# x").content_type == "text/html; charset=utf-8"
    text = view("a.py", b"# x").body.decode()
    assert "<pre># x</pre>" in text
    assert "<h1>" not in text
    assert view("a.md", b"\xff\xfe# x").content_type == "application/octet-stream"
    assert view("a.txt", b"nul\x00inside").content_type == "application/octet-stream"
    assert view("a.txt", b"").content_type == "text/html; charset=utf-8"
    assert view("a.svg", b"<svg onload=alert(1)/>").content_type == "text/html; charset=utf-8"


def test_page_title_and_header_escape_the_name() -> None:
    page = view('<b>"x".md', b"hi").body.decode()
    assert "<title>&lt;b&gt;&quot;x&quot;.md</title>" in page
    assert "<b>" not in page


def test_content_disposition_is_ascii_and_quotes_the_name() -> None:
    value = content_disposition("inline", 'a "b"\\c d é.md')
    value.encode("ascii")
    assert value == (
        "inline; filename=\"a _b__c d _.md\"; filename*=UTF-8''a%20%22b%22%5Cc%20d%20%C3%A9.md"
    )
