"""Matrix text <-> the gateway's text part (the Signal shape).

A text part is plain text plus `styles` ranges and `mentions`, offsets in UTF-16
code units, each mention one U+FFFC in the text. Matrix carries `body` (plain)
and optionally `formatted_body` (HTML, org.matrix.custom.html) with user pills
(<a href="https://matrix.to/#/@user:server">Name</a>).

Outbound: the gateway renders the ranges into HTML here, once, for every
consumer; text is otherwise final as the consumer sent it (no Markdown).
Inbound: the HTML is read back into text, ranges and mentions.
"""
from __future__ import annotations

import html
import re
from html.parser import HTMLParser
from urllib.parse import quote, unquote

MARK = "￼"
TAGS = {"BOLD": ("<strong>", "</strong>"), "ITALIC": ("<em>", "</em>"),
        "STRIKETHROUGH": ("<del>", "</del>"), "MONOSPACE": ("<code>", "</code>"),
        "SPOILER": ("<span data-mx-spoiler>", "</span>")}
ORDER = ["SPOILER", "BOLD", "ITALIC", "STRIKETHROUGH", "MONOSPACE"]    # outermost first
STYLE_OF = {"strong": "BOLD", "b": "BOLD", "em": "ITALIC", "i": "ITALIC", "del": "STRIKETHROUGH",
            "s": "STRIKETHROUGH", "strike": "STRIKETHROUGH", "code": "MONOSPACE", "pre": "MONOSPACE"}
BLOCKS = {"p", "div", "pre", "blockquote", "ul", "ol", "li", "h1", "h2", "h3", "h4", "h5", "h6", "tr"}
PILL = re.compile(r"^https://matrix\.to/#/(@[^/?]+)")


def units(s: str) -> int:
    return len(s.encode("utf-16-le")) // 2


def user_link(user_id: str) -> str:
    return "https://matrix.to/#/" + quote(user_id, safe="@:")


def permalink(room_id: str, event_id: str | None = None, via: str | None = None) -> str:
    """matrix.to link to a room or an event. Room v12 ids carry no server, so `via` says where to look."""
    link = "https://matrix.to/#/" + quote(room_id, safe="!")
    if event_id:
        link += "/" + quote(event_id, safe="$")
    return link + (f"?via={quote(via)}" if via else "")


def render(text: str, styles: list[dict] | None, mentions: list[dict] | None, name_of) -> dict:
    """A text part -> Matrix content fields: body, and formatted_body when it has styles or mentions.
    `name_of(user_id)` gives the display name put where a mention's U+FFFC was."""
    styles, mentions = styles or [], mentions or []
    at_mention = {m["start"]: m["id"] for m in mentions}
    body, segs, cur, buf, at = [], [], None, [], 0
    for ch in text:
        active = frozenset(s["style"] for s in styles if s["start"] <= at < s["start"] + s["length"])
        uid = at_mention.get(at) if ch == MARK else None
        piece = ("pill", uid) if uid else ("text", ch)
        body.append(name_of(uid) if uid else ch)
        if active != cur and buf:
            segs.append((cur, buf))
            buf = []
        cur = active
        buf.append(piece)
        at += units(ch)
    if buf:
        segs.append((cur, buf))
    out: dict = {"body": "".join(body)}
    users = list(dict.fromkeys(m["id"] for m in mentions))
    if users:
        out["m.mentions"] = {"user_ids": users}
    if not styles and not mentions:
        return out
    parts = []
    for active, pieces in segs:
        inner = "".join(f'<a href="{html.escape(user_link(v), quote=True)}">{html.escape(name_of(v))}</a>'
                        if k == "pill" else html.escape(v, quote=False) for k, v in pieces)
        inner = inner.replace("\n", "<br>")
        order = [s for s in ORDER if s in (active or ())]
        parts.append("".join(TAGS[s][0] for s in order) + inner + "".join(TAGS[s][1] for s in reversed(order)))
    out.update(format="org.matrix.custom.html", formatted_body="".join(parts))
    return out


class _Reader(HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.text: list[str] = []
        self.at = 0
        self.styles: list[dict] = []
        self.mentions: list[dict] = []
        self.open: list[tuple[str, str | None, int]] = []      # (tag, style, start)
        self.skip = 0                                          # inside <mx-reply> or a pill
        self.li: list[int] = []

    def _put(self, s: str) -> None:
        if s:
            self.text.append(s)
            self.at += units(s)

    def _newline(self) -> None:
        if self.text and not "".join(self.text[-1:]).endswith("\n"):
            self._put("\n")

    def handle_starttag(self, tag, attrs):
        a = dict(attrs)
        if self.skip:
            if tag in ("mx-reply", "a"):
                self.skip += 1
            return
        if tag == "mx-reply":
            self.skip = 1
            return
        if tag == "a" and (m := PILL.match(a.get("href") or "")):
            self.mentions.append({"id": unquote(m.group(1)), "start": self.at, "length": 1})
            self._put(MARK)
            self.skip = 1
            return
        if tag == "br":
            self._put("\n")
            return
        if tag in BLOCKS:
            self._newline()
        if tag == "li":
            self._put("- ")
        style = STYLE_OF.get(tag) or ("SPOILER" if "data-mx-spoiler" in a else None)
        if tag == "img":
            self._put(a.get("alt") or a.get("title") or "")
            return
        self.open.append((tag, style, self.at))

    def handle_endtag(self, tag):
        if self.skip:
            if tag in ("mx-reply", "a"):
                self.skip -= 1
            return
        for i in range(len(self.open) - 1, -1, -1):
            if self.open[i][0] == tag:
                _, style, start = self.open.pop(i)
                if style and self.at > start:
                    self.styles.append({"start": start, "length": self.at - start, "style": style})
                break
        if tag in BLOCKS:
            self._newline()

    def handle_data(self, data):
        if not self.skip:
            self._put(data)


def read(content: dict) -> tuple[str, list[dict], list[dict]]:
    """Matrix message content -> (text, styles, mentions). Without HTML the body is the text, less
    any reply fallback ("> " lines before a blank line), and mentions cannot be placed."""
    fb = content.get("formatted_body")
    if content.get("format") == "org.matrix.custom.html" and isinstance(fb, str):
        r = _Reader()
        r.feed(fb)
        r.close()
        text = "".join(r.text)
        stripped = text.rstrip("\n")
        cut = units(stripped)
        styles = [{**s, "length": min(s["length"], cut - s["start"])} for s in r.styles if s["start"] < cut]
        return stripped, sorted(styles, key=lambda s: (s["start"], s["style"])), r.mentions
    body: str = content["body"] if isinstance(content.get("body"), str) else ""
    if (content.get("m.relates_to") or {}).get("m.in_reply_to") and body.startswith("> "):
        lines = body.split("\n")
        while lines and lines[0].startswith(">"):
            lines.pop(0)
        if lines and not lines[0].strip():
            lines.pop(0)
        body = "\n".join(lines)
    return body, [], []
