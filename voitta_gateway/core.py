"""The gateway core: identity, policy, inbound normalization into events, outbound commands.

Adapters call `inbound_*` / `receipt` / `channel_state`; the API calls
`send_message` & co. Conversation logic lives in the agents, not here; what
lives here is what must hold across every channel: who may reach the agent,
who opted out, and that every event is persisted before anyone sees it.
"""
from __future__ import annotations

import asyncio
import json
import logging
import mimetypes
import re
import time
import traceback
from datetime import datetime, timedelta, timezone
from pathlib import Path

import httpx

from . import scrub
from .adapters.base import CallAdapter, Inbound, MessagingAdapter, NotMember, PermanentError, Unsupported
from .config import ADDRESSED, GROUP_KEY, MESSAGING, Config, is_account
from .context import UnaddressedBuffer
from .events import EventLog, matches, ms_to_iso
from .store import Store, new_id

log = logging.getLogger(__name__)


class ApiError(Exception):
    def __init__(self, status: int, code: str, message: str):
        super().__init__(message)
        self.status, self.code, self.message = status, code, message


def digits(s: str) -> str:
    return re.sub(r"\D", "", s or "")


STYLES = {"BOLD", "ITALIC", "SPOILER", "STRIKETHROUGH", "MONOSPACE"}


MENTION_MARK = "\ufffc".encode("utf-16-le")                  # Signal puts each mention on one U+FFFC
MENTION_ID = re.compile(r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}|\+[0-9]{6,15}"
                        r"|@[^\s:]+:\S+")                    # Signal ACI or number; Matrix user id


def units(text: str) -> int:
    """Length in UTF-16 code units: what Signal counts for its limit and for style/mention offsets."""
    return len(text.encode("utf-16-le")) // 2


class Identity:
    """person_id <-> platform addresses. A lookup only: sessions stay per conversation."""

    def __init__(self, cfg: Config):
        self.by_addr: dict[tuple[str, str], str] = {}
        self.persons = cfg.persons
        for pid, p in cfg.persons.items():
            for ch in ADDRESSED:
                for addr in getattr(p, ch):
                    self.by_addr[(ch, self._norm(ch, addr))] = pid
                    if ch == "slack" and "/" in addr:          # events carry the bare user id
                        self.by_addr[(ch, addr.split("/", 1)[1])] = pid

    @staticmethod
    def _norm(channel: str, addr: str) -> str:
        if channel == "phone" or (channel == "signal" and addr.startswith("+")):
            return "+" + digits(addr)
        return addr.lower() if channel == "signal" else addr

    def lookup(self, channel: str, *addrs: str | None) -> str | None:
        for a in addrs:
            if not a:
                continue
            candidates = [a]
            if channel == "slack" and "/" in a:
                candidates.append(a.split("/", 1)[1])
            for c in candidates:
                pid = self.by_addr.get((channel, self._norm(channel, c)))
                if pid:
                    return pid
        return None

    def addresses(self, person_id: str) -> dict[str, list[str]]:
        p = self.persons.get(person_id)
        if not p:
            raise ApiError(404, "unknown_person", person_id)
        return {ch: getattr(p, ch) for ch in ADDRESSED}


class Gateway:
    def __init__(self, cfg: Config, store: Store | None = None):
        self.cfg = cfg
        self.store = store or Store(cfg.data_path / "gateway.db")
        self.events = EventLog(self.store)
        self.identity = Identity(cfg)
        self.messaging: dict[str, MessagingAdapter] = {}
        self.voice: dict[str, CallAdapter] = {}
        self.channel_up: dict[str, bool] = {}
        self.channel_since: dict[str, str] = {}               # when channel_up last changed (ISO)
        self.outbox = None        # set by app wiring (outbox.Outbox)
        self.calls = None         # set by app wiring (calls.CallManager)
        self._speech_http: httpx.AsyncClient | None = None
        self.start_tasks: list[asyncio.Task] = []
        self.unaddressed = UnaddressedBuffer()     # memory only (#29): never stored, gone on restart
        # (conversation_id, sender id) -> (message_id, route, sent ms, received at) of the sender's
        # last addressed group message, for a file-only message right behind it (file_followup_s).
        # route is a consumer, or None for every consumer. Written only while the window is on.
        self._last_addressed: dict[tuple[str, str], tuple[str, str | None, int, float]] = {}

    def source(self, channel: str) -> str:
        return f"/gateway/{channel}"

    # ================================================================ policy
    def allowed(self, channel: str, sender_id: str, person_id: str | None,
                key: dict | None = None, kind: str | None = None) -> bool:
        if kind == "group" and key is not None:
            label = self.listed(channel, key)
            if label and self.cfg.conversations[label].admit == "members" and self._seen_closed(label):
                return True                       # a member of a group last seen closed
        al = self.cfg.policy.inbound_allowlist
        if al == "*" or (person_id and person_id in al):
            return True
        return self.store.one("SELECT 1 FROM approved WHERE channel=? AND sender=?",
                              channel, sender_id) is not None

    def listed(self, channel: str, key: dict) -> str | None:
        """The `conversations` label of a group conversation, or None if it is not
        listed. Signal keys a group as {"group": id}, Slack a channel as
        {"channel": id}, Matrix a room as {"room": id} (GROUP_KEY)."""
        value = key.get(GROUP_KEY.get(channel, "group"))
        for label, conv in self.cfg.conversations.items():
            if conv.channel == channel and conv.key == value:
                return label
        return None

    def closed(self, channel: str, key: dict, kind: str) -> bool:
        """A group that is not listed under `conversations`. Its traffic is dropped
        before anything is stored."""
        return kind == "group" and self.listed(channel, key) is None

    def opted_out(self, channel: str, address: str | None) -> bool:
        return bool(address) and self.store.one(
            "SELECT 1 FROM optouts WHERE channel=? AND address=?", channel, address) is not None

    def emergency(self, number: str) -> bool:
        d = digits(number)
        return self.cfg.policy.block_emergency_numbers and any(
            d == e or (len(d) <= 4 and d.endswith(e)) for e in self.cfg.policy.emergency_numbers)

    # ================================================================ addressing (#1 item 3)
    @property
    def shared(self) -> bool:
        """A conversations map or a direct_consumer is configured: consumers share the account."""
        a = self.cfg.adapters
        return (bool(self.cfg.conversations)
                or any(getattr(getattr(a, ch), "direct_consumer", None) for ch in MESSAGING))

    def shared_on(self, channel: str) -> bool:
        """`shared`, for one channel: Matrix accounts each have an owner, so consumers share the
        Matrix channel whatever else is configured, and only that channel."""
        return self.shared or channel == "matrix"

    def _agent(self, name: str | None) -> bool:
        """A configured consumer without the admin scope: one that a conversation can be routed to.
        An operator's admin send does not take a conversation over."""
        c = self.cfg.consumers.get(name or "")
        return c is not None and "admin" not in c.scopes

    def serving(self, channel: str, key: dict, kind: str) -> list[str] | None:
        """Consumers that serve a conversation, default addressee first.

        None: every consumer (no map covers it, or its map entry names no one).
        []: none but admin tokens (a group missing from a non-empty map).
        A direct conversation is served by the consumers that have sent into it, latest first,
        then the adapter's direct_consumer: a reply goes on with whoever spoke last."""
        if kind == "direct":
            d = getattr(getattr(self.cfg.adapters, channel, None), "direct_consumer", None)
            if not d:
                return None
            cid = self.conv_id(channel, key, kind)
            sent = [r["consumer"] for r in self.store.q(
                "SELECT consumer FROM messages WHERE conversation_id=? AND direction='out'"
                " AND consumer IS NOT NULL GROUP BY consumer ORDER BY MAX(created) DESC", cid)]
            sent = [s for s in sent if self._agent(s)]
            return sent + ([d] if d not in sent else [])
        if not self.cfg.conversations:
            return None
        label = self.listed(channel, key)
        if label is None:
            return []
        return list(self.cfg.conversations[label].consumers) or None

    def addressing(self, channel: str, key: dict, kind: str, text: str = "", target=None,
                   about: bool = False) -> dict:
        """Who an inbound event is for, so a shared account's consumers each see only their own.

        In order: the consumer that sent the message being replied to, reacted to or edited (on
        Slack, its latest post in the thread; for a human's message, the consumer it went to), then
        the consumer whose name keyword comes first in the text, then the conversation's default. `addressed_to: null` means every consumer, as before the
        map existed; "" means none but admin tokens."""
        out = {"addressed_to": None}
        label = self.listed(channel, key) if kind == "group" else None
        if label:
            out["conversation"] = label
        serving = self.serving(channel, key, kind)
        if serving is None:
            return out
        if not serving:
            out["addressed_to"] = ""
            return out
        # Our message's sender, or the consumer a human's message went to (edits, deletes, reactions)
        # A reply or quote follows the agent that sent the quoted message. An edit, delete or
        # reaction (`about`) also follows a human's message to the consumer it went to; a new
        # message quoting a human does not, so the name said in it still decides.
        # A reaction, edit, delete or click (`about`) follows the post's own consumer, which may
        # listen for exactly those. A new message quoting a post goes to it only if it reads
        # messages: a send-only consumer (a digest poster) never would, so the quote falls through
        # to the name said, else the default, instead of being lost.
        if (target is not None and target["consumer"] in serving
                and (about or (target["direction"] == "out" and self._reads_messages(target["consumer"])))):
            out["addressed_to"] = target["consumer"]
            return out
        # The name said, else the default: the first serving consumer that reads messages
        readers = self._readers(serving)
        out["addressed_to"] = self._named(readers, text) or readers[0]
        return out

    def _readers(self, serving: list[str] | None) -> list[str] | None:
        """The serving consumers that read messages, or all of them if none does."""
        if not serving:
            return serving
        return [n for n in serving if self._reads_messages(n)] or serving

    def _reads_messages(self, name: str) -> bool:
        c = self.cfg.consumers.get(name)
        return c is not None and matches("ai.voitta.message.received.v1", c.events)

    def _named(self, serving: list[str] | None, text: str) -> str | None:
        """The serving consumer whose name keyword comes first in the text, if any."""
        best = None
        for name in serving or []:
            for word in self.cfg.consumers[name].names:
                # a whole word, optionally @-prefixed, said to someone: not inside an address, a
                # URL or path, a dotted or hyphenated name, a #tag or a host:port ("ada: hi" counts)
                m = re.search(rf"(?<![\w.@/#:\-])@?{re.escape(word)}(?![\w@/#]|[.:\-]\S)",
                              text or "", re.IGNORECASE)
                if m and (best is None or m.start() < best[0]):
                    best = (m.start(), name)               # the name said first is the one addressed
        return best[1] if best else None

    def conversations(self, consumer: str | None) -> list[dict]:
        """The listed group conversations a consumer serves, by label, so it can find the groups it
        is in without holding their ids. An entry that names no consumer is served by every one.
        `default` is the consumer an unaddressed message goes to (null when it goes to all).
        Admin tokens (and an unconfigured consumer, as check_scope treats it) see every entry. A
        conversation whose channel has no adapter here is left out: nothing can be sent to it."""
        c = self.cfg.consumers.get(consumer or "")
        everything = c is None or "admin" in c.scopes
        out = []
        for label, conv in self.cfg.conversations.items():
            if conv.channel not in self.messaging:
                continue
            serving = list(conv.consumers)
            if serving and consumer not in serving and not everything:
                continue
            readers = self._readers(serving)
            out.append({"label": label, "channel": conv.channel, "consumers": serving,
                        "default": readers[0] if readers else None})
        return out

    # ================================================================ /help (shared accounts)
    _HELP = re.compile(r"/help(?:\s+@?(\S+))?\s*", re.IGNORECASE)

    def _help(self, channel: str, key: dict, kind: str, text: str) -> tuple[str | None, str | None]:
        """`/help` and `/help <agent>` on a shared account, where one sender name hides several
        agents. (reply, None): the gateway answers itself -- the roster, or the `about` of an agent
        that does not read messages. (None, consumer): that agent answers. (None, None): not a help
        command, or nothing is shared."""
        m = self._HELP.fullmatch(text or "")
        if not m or not self.shared_on(channel):
            return None, None
        serving = self.serving(channel, key, kind)
        agents = [n for n in (serving if serving is not None else self.cfg.consumers) if self._agent(n)]
        default = self._readers(serving)[0] if serving else None
        mode = "direct" if kind == "direct" else (
            getattr(getattr(self.cfg.adapters, channel, None), "groups", None)
            or getattr(getattr(self.cfg.adapters, channel, None), "channels", None) or "mention")
        limit = getattr(self.messaging.get(channel), "capabilities", {}).get("max_text_bytes") or 0
        want = (m.group(1) or "").lower()
        if not want:
            return self._roster(agents, default, mode, limit), None
        hit = next((n for n in agents if want in {n.lower(), (self.cfg.consumers[n].label or "").lower(),
                                                  *(w.lower() for w in self.cfg.consumers[n].names)}), None)
        if hit and self._reads_messages(hit):
            return None, hit
        if hit:
            return self._describe(hit, hit == default, mode), None
        name = m.group(1)[:40]                                    # echoed: bounded
        return f"No agent called {name} here.\n\n" + self._roster(agents, default, mode, limit), None

    def _without_self(self, m: Inbound) -> str:
        """The message text with mentions of this account removed, and only those: on Signal the
        U+FFFC at each mention marked `self` (offsets in UTF-16 units into the one text part), on
        Slack `<@bot_user>`."""
        parts = [p.get("text", "") for p in m.parts if p.get("type") == "text"]
        if not parts:
            return ""
        first = parts[0]
        selves = {x.get("start") for x in (m.extra or {}).get("mentions") or [] if x.get("self")}
        if selves:
            kept, at = [], 0
            for ch in first:
                if not (ch == "\ufffc" and at in selves):
                    kept.append(ch)
                at += units(ch)
            first = "".join(kept)
        bot = getattr(self.messaging.get(m.channel), "bot_user", None)
        if bot:
            first = re.sub(rf"<@{re.escape(bot)}(?:\|[^>]*)?>", "", first)
        return " ".join([first, *parts[1:]]).strip()

    def _roster(self, agents: list[str], default: str | None, mode: str, limit: int = 0) -> str:
        """Everyone serving here. Past the adapter's size limit the `about` lines go first."""
        for about in (True, False):
            lines = ["This account is shared; these agents answer here:"]
            lines += [f"• {self._describe(n, n == default, mode, about)}" for n in agents]
            lines.append("Say /help <agent-name> to describe an agent.")
            out = "\n".join(lines)
            if not limit or len(out.encode("utf-8")) <= limit - 200:   # room for the "No agent" line
                break
        return out

    def _describe(self, name: str, default: bool, mode: str, about: bool = True) -> str:
        """One agent and how to reach it, as this conversation's mode really routes: a name
        addresses an agent by itself only under groups: names or all, and in a DM."""
        c = self.cfg.consumers[name]
        out = (c.label or name) + (f": {c.about}" if c.about and about else "")
        if not self._reads_messages(name):
            how = "posts only; it does not read messages"
        else:
            said = f'"{c.names[0]}"' if c.names else None
            if mode == "direct":
                ways = [f"say {said}"] if said else []
                ways += ["write here"] if default else []
            elif mode in ("names", "all"):
                ways = [f"say {said}"] if said else []
                ways += ["mention this account"] if default else []
            elif default:                                         # a mention alone reaches the default
                ways = ["mention this account"]
            else:
                ways = [f"mention this account and say {said}"] if said else []
            how = " or ".join(ways) or "reply to one of its messages"
        return f"{out} ({how})"

    # ---------------------------------------------------------------- admit: members
    # Members are admitted only while the group was last seen closed, so a group
    # opened from a phone (link on, anyone may add) falls back to the allowlist for
    # every consumer, not only for those that check. Unknown or stale is not closed.
    # The reads happen in _openness_loop, never on the inbound path: that runs
    # inside signal-cli's reader, which is the only thing that could read the reply.
    _OPENNESS_EVERY = 30.0
    _OPENNESS_TTL = 90.0

    def _seen_closed(self, label: str) -> bool:
        hit = getattr(self, "_openness", {}).get(label)
        return bool(hit) and time.time() - hit[0] < self._OPENNESS_TTL and not hit[1]

    def _forget_openness(self, label: str) -> None:
        """A failed or refused read is not "still closed": members are not admitted, and the
        group's buffered unaddressed text is dropped."""
        getattr(self, "_openness", {}).pop(label, None)
        self.unaddressed.drop_group(label)

    async def _openness_loop(self) -> None:
        """Re-read the openness of every `admit: members` group and every group that holds
        unaddressed text (#29), every _OPENNESS_EVERY seconds."""
        labels = [l for l, c in self.cfg.conversations.items()
                  if c.admit == "members" or c.unaddressed_context is not None]
        unreadable: set[str] = set()
        while labels:
            failed = False
            for label in labels:
                try:
                    await self._group_info(label)
                except Exception as exc:          # noqa: BLE001 -- unknown admits no one by membership
                    failed = True
                    if label in getattr(self, "_openness", {}) or label not in unreadable:
                        # Before its channel first comes up (startup) this is expected, not a warning.
                        up = self.channel_up.get(self.cfg.conversations[label].channel)
                        log.log(logging.WARNING if up else logging.INFO,
                                "group %s: could not read its openness (%s); admitting no one by"
                                " membership until it can be read", label, type(exc).__name__)
                    unreadable.add(label)
                    self._forget_openness(label)
                else:
                    unreadable.discard(label)
            # Soon again after a failure: at startup signal-cli is not connected yet.
            await asyncio.sleep(2.0 if failed else self._OPENNESS_EVERY)

    async def _group_info(self, label: str) -> dict:
        conv = self.cfg.conversations[label]
        info = await self.adapter(conv.channel).group_info({GROUP_KEY.get(conv.channel, "group"): conv.key})
        if not hasattr(self, "_openness"):
            self._openness = {}
        self._openness[label] = (time.time(), list(info["open"]))
        if conv.unaddressed_context is not None:
            if info["open"]:
                self.unaddressed.drop_group(label)                # an open group holds nothing
            else:
                self.unaddressed.saw_members(label, info["members"], conv.unaddressed_context.max_messages,
                                             conv.unaddressed_context.max_age_s)
        return info

    async def members(self, label: str, consumer: str | None) -> dict:
        """A listed group's members and how open it is, for a consumer that serves it. Names
        come from `persons` only, never from profiles: anyone can call themselves anything."""
        if label not in {c["label"] for c in self.conversations(consumer)}:
            raise ApiError(404, "unknown_conversation", label)
        conv = self.cfg.conversations[label]
        try:
            try:
                info = await self._group_info(label)
            except Exception:
                self._forget_openness(label)                      # a failed read is not "still closed"
                raise
        except Unsupported as exc:
            raise ApiError(422, "unsupported", str(exc))
        except NotMember as exc:
            raise ApiError(409, "not_member", str(exc))
        except Exception as exc:                  # signal-cli down, slow or refusing: retry later
            self._log_failed(f"reading group {label}", exc)
            raise ApiError(503, "unavailable", type(exc).__name__)
        out = []
        for mem in info["members"]:
            pid = self.identity.lookup(conv.channel, mem["id"], mem.get("number"))
            p = self.cfg.persons.get(pid) if pid else None
            out.append({"id": mem["id"], "admin": mem["admin"], "self": bool(mem.get("self")),
                        "person_id": pid, "agent": bool(p and p.agent)})
        # The id that a send to the label gets. It stands next to the members, because gateway.yaml
        # can give a label to another group.
        _, cid, _ = self.resolve_target({"conversation": label})
        return {"label": label, "conversation_id": cid, "admit": conv.admit, "members": out,
                "open": bool(info["open"]), "reasons": info["open"]}

    def check_scope(self, consumer: str | None, channel: str, key: dict, kind: str, op: str = "act") -> None:
        """A consumer acts (sends, reacts, types, reads history) only in conversations that it serves.
        A direct conversation with no messages yet may be started by any consumer, which then serves
        it too. Admin tokens are exempt; with nothing shared configured, nothing is scoped."""
        c = self.cfg.consumers.get(consumer or "")
        if c is None or "admin" in c.scopes:
            return
        if self.closed(channel, key, kind):
            raise ApiError(403, "not_listed", "that group is not in the gateway's conversations map")
        serving = self.serving(channel, key, kind)
        if serving is None or consumer in serving:
            return
        if kind == "direct" and op == "send":
            cid = self.conv_id(channel, key, kind)
            if self.store.one("SELECT 1 FROM messages WHERE conversation_id=?", cid) is None:
                return
            raise ApiError(403, "forbidden_conversation", f"{consumer} does not serve that direct conversation")
        if not serving:
            raise ApiError(403, "not_listed", "that conversation is not in the gateway's conversations map")
        raise ApiError(403, "forbidden_conversation", f"{consumer} does not serve that conversation")

    # ================================================================ inbound
    def channel_state(self, channel: str, up: bool, detail: str = "") -> None:
        if self.channel_up.get(channel) == up:
            return
        self.channel_up[channel] = up
        self.channel_since[channel] = ms_to_iso(time.time() * 1000)
        self.events.append("channel.up" if up else "channel.down", self.source(channel),
                           {"channel": channel, "detail": detail})

    def _resolve_reply(self, cid: str, platform_id: str | None) -> str | None:
        if not platform_id:
            return None
        row = self.store.message_by_platform(cid, platform_id)
        return row["id"] if row else None

    # ================================================================ voice clips
    async def _transcribe(self, parts: list[dict]) -> None:
        """Add `transcript` to audio file parts through the voitta-speech API, if configured.
        Parts that already carry a transcript (Slack's own) are left alone."""
        sp = self.cfg.speech
        if not sp:
            return
        for p in parts:
            if (p.get("type") != "file" or not p.get("attachment_id") or p.get("transcript")
                    or not str(p.get("content_type") or "").startswith("audio/")):
                continue
            row = self.store.file(p["attachment_id"])
            if not row:
                continue
            if self._speech_http is None:
                self._speech_http = httpx.AsyncClient(base_url=sp.url, timeout=sp.timeout_s, headers={
                    "Authorization": f"Bearer {self.cfg.secret(sp.token_secret)}"})
            try:
                with open(row["path"], "rb") as f:
                    data = f.read()
                params = {"language": sp.language} if sp.language else {}
                r = await self._speech_http.post("/v1/speech/transcribe", content=data, params=params,
                                                 headers={"Content-Type": p["content_type"]})
                r.raise_for_status()
                out = r.json()
                p.update(transcript=out.get("text", ""), transcript_source="voitta-speech",
                         duration_s=out.get("duration_s"))
            except Exception as e:
                log.warning("transcribing %s failed: %s", p["attachment_id"], e)
                p["transcript_error"] = str(e)[:300]

    async def inbound_message(self, m: Inbound) -> dict | None:
        if self.closed(m.channel, m.conversation_key, m.kind):
            return None                                           # policy: unlisted group
        number = m.sender.get("number") if m.kind == "direct" else None
        peer = self._peer(m.conversation_key) or ""
        if number and not self.store.find_conversation(m.channel, m.conversation_key):
            # A DM we started under their number becomes theirs: re-keyed to their account, so
            # replies follow the person, not whoever holds the number later. Only while it is still
            # keyed by the number, so a recycled number never lands a new owner in someone's DM.
            started = self.store.find_conversation(m.channel, self.messaging[m.channel].direct_key(number))
            if (started and self.store.alias(m.channel, peer) in (None, started)
                    and not any(a != peer for a in self.store.aci_aliases(m.channel, started))):
                self.store.rekey(started, m.conversation_key)
                self.store.drop_alias(m.channel, peer)            # the key now says it
        cid = self.conv_id(m.channel, m.conversation_key, m.kind)
        if self.store.message_by_platform(cid, m.platform_id):
            return None                                           # platform redelivery
        m.sender.setdefault("kind", "human")
        person = self.identity.lookup(m.channel, m.sender.get("id"), m.sender.get("number"))
        text = " ".join(p.get("text", "") for p in m.parts if p.get("type") == "text").strip()

        # opt-out / opt-in keywords, 1:1 only
        if m.kind == "direct" and text:
            word = text.upper()
            if word in {k.upper() for k in self.cfg.policy.opt_out_keywords}:
                self.store.x("INSERT OR REPLACE INTO optouts VALUES (?,?,?)",
                             m.channel, m.sender["id"], time.time())
                self.store.add_message(cid, "in", m.platform_id, "received")
                return self.events.append("contact.opted_out", self.source(m.channel),
                                          {"channel": m.channel, "conversation_id": cid,
                                           "address": m.sender["id"], "person_id": person,
                                           **self.addressing(m.channel, m.conversation_key, m.kind)},
                                          subject=cid, time=ms_to_iso(m.time_ms))
            if word == "START" and self.opted_out(m.channel, m.sender["id"]):
                self.store.x("DELETE FROM optouts WHERE channel=? AND address=?", m.channel, m.sender["id"])
                self.events.append("contact.opted_in", self.source(m.channel),
                                   {"channel": m.channel, "conversation_id": cid,
                                    "address": m.sender["id"], "person_id": person,
                                    **self.addressing(m.channel, m.conversation_key, m.kind)},
                                   subject=cid, time=ms_to_iso(m.time_ms))

        if m.kind == "direct" and m.sender.get("number"):
            self.store.set_alias(m.channel, m.sender["number"], cid)   # a send to the number lands here too
        mid = self.store.add_message(cid, "in", m.platform_id, "received", thread=m.thread_platform)
        target = self.store.message_by_platform(cid, m.reply_to_platform) if m.reply_to_platform else None
        if m.thread_platform:                                     # Slack: the agent that posted last in the thread
            target = next((r for r in self.store.q(
                "SELECT * FROM messages WHERE conversation_id=? AND direction='out' AND consumer IS NOT NULL"
                " AND thread_platform_id=? ORDER BY created DESC", cid, m.thread_platform)
                if self._agent(r["consumer"])), target)
        # A vote on a poll is for the consumer that sent the poll, as a reaction is for the
        # post's: it mentions nobody, so a group would otherwise hold it as unaddressed.
        # Only a poll this gateway sent counts, and only the options it has.
        poll = None
        for p in m.parts:
            if p.get("type") == "poll_vote" and p.get("poll"):
                row = self.store.message_by_platform(cid, p["poll"])
                sent = json.loads(row["parts"]) if row is not None and row["parts"] else []
                made = next((q for q in sent if q.get("type") == "poll"), None)
                if made is not None and row["direction"] == "out" and row["consumer"]:
                    p["poll_message_id"] = row["id"]
                    given = p.get("options") or []
                    p["options"] = [i for i in given if isinstance(i, int) and 0 <= i < len(made.get("options") or [])]
                    if given and not p["options"]:
                        return None                       # no option of this poll: not a withdrawal
                    poll = row
        if poll is not None:
            target = poll
        data = {
            "message_id": mid, "conversation_id": cid, "channel": m.channel,
            "conversation_kind": m.kind, "sender": m.sender, "person_id": person,
            "parts": m.parts, "reply_to": self._resolve_reply(cid, m.reply_to_platform),
            "thread": m.thread_platform, "addressed": m.addressed,
            **self.addressing(m.channel, m.conversation_key, m.kind, text, target, about=poll is not None),
        }
        if poll is not None and data.get("addressed_to") != "":
            # The poll's sender, whatever the map's default is: an admin consumer may send where
            # another serves, and unrestricted serving (null) says every consumer. A sender that
            # serves here no more gets nothing, and nobody else does: admin tokens only
            owner, serving = poll["consumer"], self.serving(m.channel, m.conversation_key, m.kind)
            c = self.cfg.consumers.get(owner)
            data["addressed_to"] = owner if (serving is None or owner in serving
                                             or (c is not None and "admin" in c.scopes)) else ""
            m.addressed = data["addressed"] = True
        if m.extra:
            data.update(m.extra)
        if m.addressee and self._agent(m.addressee):
            # The platform says whom: a mention of a consumer's own account, or a direct message to it
            serving = self.serving(m.channel, m.conversation_key, m.kind)
            if serving is None or m.addressee in serving:
                data["addressed_to"] = m.addressee
        if poll is None and self.allowed(m.channel, m.sender["id"], person, m.conversation_key, m.kind):
            # "@account /help" and "/help @account" count; a mention of anyone else does not.
            # Not with a vote on our poll in it: the vote is its poll's sender's, whatever it says
            reply, route = self._help(m.channel, m.conversation_key, m.kind, self._without_self(m))
            if reply is not None:                                 # the gateway answers; no agent gets it
                try:
                    self.send_message(None, {"to": {"conversation_id": cid}, "reply_to": mid,
                                             "parts": [{"type": "text", "text": reply}]})
                    self._record(data, ms_to_iso(m.time_ms))
                    return None
                except ApiError as exc:                           # opted out, too long: the agent gets it
                    log.warning("/help reply not sent (%s); passing the message on", exc.code)
            if route:                                             # "/help <agent>": that agent answers
                m.addressed = data["addressed"] = True
                data["addressed_to"] = route
        if (m.kind == "group" and not m.addressed
                and getattr(getattr(self.cfg.adapters, m.channel, None), "groups", None) == "names"
                and self._named(self._readers(self.serving(m.channel, m.conversation_key, m.kind)), text)):
            m.addressed = data["addressed"] = True              # groups: names -- saying an agent's name
        if m.kind == "group" and not m.addressed and (follow := self._follows(cid, m)):
            # A picture sent as its own message right after the sender's addressed text: it goes
            # to the same consumer, marked as continuing that message
            m.addressed = data["addressed"] = True
            data["continues"], data["addressed_to"] = follow
        if m.kind == "group" and not m.addressed:
            # Policy: groups need a mention. Kept: only that a human or an agent spoke, and when,
            # so a consumer can tell "a person spoke here since" without the words or who it was.
            self.store.set_message(mid, status="unaddressed", time=ms_to_iso(m.time_ms),
                                   sender=json.dumps(self._kind_of(m.sender, person)))
            if self.allowed(m.channel, m.sender["id"], person, m.conversation_key, m.kind):
                # Not a held sender's: their words reach no consumer until an admin approves them
                self._hold_unaddressed(m.channel, m.conversation_key, mid, ms_to_iso(m.time_ms),
                                       m.sender, person, m.parts, (m.extra or {}).get("mentions"))
            return None
        if data["addressed_to"]:
            self.store.set_message(mid, consumer=data["addressed_to"])   # its edits and reactions follow it
        if not self.allowed(m.channel, m.sender["id"], person, m.conversation_key, m.kind):
            hid = new_id("held")
            self.store.x("INSERT INTO held VALUES (?,?,?,?,?,?,?,?)", hid, m.channel, m.sender["id"],
                         cid, "message.received", json.dumps(data), ms_to_iso(m.time_ms), time.time())
            return self.events.append("message.held", self.source(m.channel),
                                      {"held_id": hid, "channel": m.channel, "conversation_id": cid,
                                       "sender": {"id": m.sender["id"]}, "person_id": person,
                                       "addressed_to": data["addressed_to"]},
                                      subject=cid, time=ms_to_iso(m.time_ms))
        await self._transcribe(data["parts"])                     # only for senders we let through
        if m.kind == "group" and data["addressed_to"] != "" and not data.get("continues"):
            self._remember_addressed(cid, m, mid, data["addressed_to"])
        self._record(data, ms_to_iso(m.time_ms))
        return self._released(self.events.append("message.received", self.source(m.channel), data,
                                                 subject=cid, time=ms_to_iso(m.time_ms)),
                              m.channel, m.conversation_key, m.kind, cid, data["addressed_to"],
                              [m.sender.get("id"), m.sender.get("number")])

    def _file_followup_s(self, channel: str) -> float:
        return getattr(getattr(self.cfg.adapters, channel, None), "file_followup_s", 0)

    def _remember_addressed(self, cid: str, m: Inbound, mid: str, route: str | None) -> None:
        window = self._file_followup_s(m.channel)
        if not window or any(p.get("type") == "poll_vote" for p in m.parts):
            return                                          # a vote is no message a photo can continue
        now = time.time()
        for k in [k for k, v in self._last_addressed.items() if v[3] < now - window - 60]:
            del self._last_addressed[k]                     # past the window, with room for late delivery
        self._last_addressed[(cid, m.sender["id"])] = (mid, route, m.time_ms, now)

    def _follows(self, cid: str, m: Inbound) -> tuple[str, str | None] | None:
        """(message_id, route) of the addressed message this file-only group message follows:
        same sender, sent within `file_followup_s` after it by the sender's own clock. Off at 0."""
        window = self._file_followup_s(m.channel)
        if not window or not m.parts or any(p.get("type") != "file" for p in m.parts):
            return None
        last = self._last_addressed.get((cid, m.sender["id"]))
        if last is None or not 0 <= m.time_ms - last[2] <= window * 1000:
            return None
        return last[0], last[1]

    def inbound_interaction(self, channel: str, key: dict, kind: str, sender_id: str,
                            target_platform: str | None, action: dict, time_ms: int) -> None:
        """A button or menu in one of our messages was used (Slack block_actions)."""
        k = self._known(channel, key, kind, sender_id)
        if not k:
            return
        cid, person = k
        row = self.store.message_by_platform(cid, target_platform) if target_platform else None
        self.events.append("interaction.received", self.source(channel),
                           {"conversation_id": cid, "message_id": row["id"] if row else None,
                            "platform_id": target_platform, "person_id": person,
                            "sender": {"id": sender_id, "kind": "human"},
                            "action_id": action.get("action_id"), "block_id": action.get("block_id"),
                            "action_type": action.get("type"), "value": action.get("value"),
                            **self._about(channel, key, kind, row)},
                           subject=cid, time=ms_to_iso(time_ms))

    def _known(self, channel: str, key: dict, kind: str, sender_id: str) -> tuple[str, str | None] | None:
        """Conversation id and person for follow-up events, or None if the sender is not let through."""
        if self.closed(channel, key, kind):
            return None
        cid = self.conv_id(channel, key, kind)
        person = self.identity.lookup(channel, sender_id)
        if not self.allowed(channel, sender_id, person, key, kind):
            return None
        return cid, person

    def _about(self, channel: str, key: dict, kind: str, row, text: str = "") -> dict:
        """Addressing for an event about an earlier message: whoever sent that message, if we did."""
        return self.addressing(channel, key, kind, text, row, about=True)

    def _held_change(self, channel: str, key: dict, kind: str, target_platform: str,
                     parts: list[dict] | None, mentions: list[dict] | None = None) -> None:
        """A held sender edited or deleted a held message: release what they last sent, or nothing.
        The edit's mentions replace the original's, since their offsets index the new text."""
        if self.closed(channel, key, kind):
            return
        row = self.store.message_by_platform(self.conv_id(channel, key, kind), target_platform)
        if not row:
            return
        for h in self.store.q("SELECT id, data FROM held WHERE conversation_id=? AND event_type='message.received'",
                              row["conversation_id"]):
            data = json.loads(h["data"])
            if data.get("message_id") != row["id"]:
                continue
            if parts is None:
                self.store.x("DELETE FROM held WHERE id=?", h["id"])
            else:
                self.store.x("UPDATE held SET data=? WHERE id=?", json.dumps({**data, "parts": parts, **({} if mentions is None else {"mentions": mentions})}),
                             h["id"])

    def inbound_edit(self, channel: str, key: dict, kind: str, sender_id: str,
                     target_platform: str, parts: list[dict], time_ms: int,
                     mentions: list[dict] | None = None, addressed: bool = False,
                     sender: dict | None = None) -> None:
        """`mentions` are the edited text's own (Signal). They replace the recorded ones: the old
        offsets index the old text, and kept beside the new one they would name the wrong
        person or point at no U+FFFC at all.

        An edit of a group message that addressed no one is not passed on: its words never
        reached a consumer, and an edit must not leak them. If the edit now addresses a consumer
        (an agent streams a placeholder, then names who it is talking to), it goes out as that
        consumer's first `message.received`, flagged `addressed_by_edit`. `addressed`: the
        adapter saw the account mentioned in the edited text."""
        k = self._known(channel, key, kind, sender_id)
        if not k:
            self._held_change(channel, key, kind, target_platform, parts, mentions)
            return
        cid, person = k
        row = self.store.message_by_platform(cid, target_platform)
        text = " ".join(p.get("text", "") for p in parts if p.get("type") == "text")
        # No text kept means deleted only where the gateway keeps the text itself (no history
        # API, as on Signal); Slack and Matrix keep it on the platform and the row has none.
        adapter = self.messaging.get(channel)
        kept_here = adapter is None or not adapter.capabilities.get("history")
        if kind == "group" and (row is None or row["status"] in ("unaddressed", "deleted")
                                or (row["parts"] is None and kept_here)):
            if row is None or row["status"] != "unaddressed":
                return                                            # unknown, or deleted: nothing to say
            named = (getattr(getattr(self.cfg.adapters, channel, None), "groups", None) == "names"
                     and self._named(self._readers(self.serving(channel, key, kind)), text))
            if not (addressed or named):
                label = self.listed(channel, key)
                if label:                                         # what an agent will be shown is the edit
                    self.unaddressed.edit(label, row["id"], self._texts(parts), mentions)
                return                                            # still addressed to no one
            data = {"message_id": row["id"], "conversation_id": cid, "channel": channel,
                    "conversation_kind": kind, "sender": {"kind": "human", **(sender or {}), "id": sender_id},
                    "person_id": person, "parts": parts, "reply_to": None, "thread": row["thread_platform_id"],
                    "addressed": True, "addressed_by_edit": True,
                    **({} if mentions is None else {"mentions": mentions}),
                    **self.addressing(channel, key, kind, text)}
            self.store.set_message(row["id"], status="received", consumer=data["addressed_to"] or None)
            self._record(data, ms_to_iso(time_ms))
            label = self.listed(channel, key)
            if label:                                             # it goes out on its own now
                self.unaddressed.drop(label, row["id"])
            self._released(self.events.append("message.received", self.source(channel), data,
                                              subject=cid, time=ms_to_iso(time_ms)),
                           channel, key, kind, cid, data["addressed_to"],
                           [sender_id, (sender or {}).get("number")])
            return
        if row and row["parts"] is not None:
            self.store.set_message(row["id"], parts=json.dumps(parts), mentions=json.dumps(mentions or []))
        self.events.append("message.edited", self.source(channel),
                           {"conversation_id": cid, "message_id": row["id"] if row else None,
                            "platform_id": target_platform, "person_id": person,
                            "sender": {"id": sender_id}, "parts": parts,
                            "thread": row["thread_platform_id"] if row else None,
                            **({} if mentions is None else {"mentions": mentions}),
                            **self._about(channel, key, kind, row, text)},
                           subject=cid, time=ms_to_iso(time_ms))

    def _kind_of(self, sender: dict, person: str | None) -> dict:
        """What an unaddressed message keeps about its sender: human or agent, never who."""
        p = self.cfg.persons.get(person or "")
        return {"kind": sender.get("kind", "human"), "agent": bool(p and p.agent)}

    # ---------------------------------------------------------------- unaddressed context (#29)
    def _context_conf(self, channel: str, key: dict, kind: str):
        """(label, bounds) of a group that opted in to unaddressed context, else (None, None)."""
        label = self.listed(channel, key) if kind == "group" else None
        conf = self.cfg.conversations[label].unaddressed_context if label else None
        return (label, conf) if conf is not None else (None, None)

    @staticmethod
    def _texts(parts: list[dict]) -> list[dict]:
        """Only the text: files, stickers and polls stay out of memory and out of the prompt."""
        return [p for p in parts or [] if p.get("type") == "text" and p.get("text")]

    def _hold_unaddressed(self, channel: str, key: dict, mid: str, at: str, sender: dict,
                          person: str | None, parts: list[dict], mentions: list[dict] | None) -> None:
        label, conf = self._context_conf(channel, key, "group")
        if label is None:
            return
        if not self._seen_closed(label):
            self.unaddressed.drop_group(label)                    # open or unknown: hold nothing
            return
        texts = self._texts(parts)
        if not texts:
            return
        # The shape of a recorded history row, so a consumer renders it with the code it has
        self.unaddressed.add(label, {"message_id": mid, "time": at, "sender": dict(sender),
                                     "person_id": person, "parts": texts, "mentions": mentions},
                             conf.max_messages, conf.max_age_s)

    def _released(self, event: dict, channel: str, key: dict, kind: str, cid: str,
                  consumer: str | None, asker: list[str | None]) -> dict:
        """Hand an addressed event the group's buffered unaddressed text, for its addressee only.
        The rows ride beside the stored event, never in it (`with_context`)."""
        label, conf = self._context_conf(channel, key, kind)
        if label is None or not consumer or not self._agent(consumer):
            return event                                          # every consumer, or admin only: no one in particular
        if not self._seen_closed(label):
            self.unaddressed.drop_group(label)
            return event
        # A post the platform took (it has a platform id): a queued or failed send was never
        # seen by the group, so the chatter before it is still news to the agent
        last = self.store.one("SELECT MAX(created) AS t FROM messages WHERE conversation_id=?"
                              " AND direction='out' AND consumer=? AND platform_id IS NOT NULL",
                              cid, consumer)
        rows = self.unaddressed.take(label, consumer, [a for a in asker if a], last["t"] if last else None,
                                     conf.max_messages, conf.max_age_s)
        self.unaddressed.attach(event["id"], label, consumer, rows, conf.max_age_s, [a for a in asker if a])
        return event

    def with_context(self, event: dict, consumer: str | None) -> dict:
        """The event as `consumer` receives it: with `unaddressed_context` when the event
        released buffered rows to it. A copy; the stored event never holds them."""
        label = self.unaddressed.label_of(event["id"])
        if label is None:
            return event
        if not self._seen_closed(label):
            # Closedness is checked again at every delivery, not only at release: a redelivery
            # after the group opened, or after its last read went stale, carries nothing
            self.unaddressed.drop_group(label)
            return event
        rows = self.unaddressed.released(event["id"], consumer)
        if rows is None:
            return event
        return {**event, "data": {**event["data"], "unaddressed_context": rows}}

    def inbound_delete(self, channel: str, key: dict, kind: str, sender_id: str,
                       target_platform: str, time_ms: int) -> None:
        k = self._known(channel, key, kind, sender_id)
        if not k:
            self._held_change(channel, key, kind, target_platform, None)
            return
        cid, person = k
        row = self.store.message_by_platform(cid, target_platform)
        if kind == "group" and (row is None or row["status"] == "unaddressed"):
            # A message no consumer saw: its deletion is not news to anyone, and saying who
            # deleted it would say who wrote it. It leaves the unaddressed history, and no later
            # edit can bring it back.
            if row:
                self.store.set_message(row["id"], status="deleted", sender=None)
                label = self.listed(channel, key)
                if label:
                    self.unaddressed.drop(label, row["id"])
            return
        if row:
            self.store.set_message(row["id"], parts=None, mentions=None,   # a mention is who was named: gone with the text
                                   files=None)
        self.events.append("message.deleted", self.source(channel),
                           {"conversation_id": cid, "message_id": row["id"] if row else None,
                            "platform_id": target_platform, "person_id": person,
                            "sender": {"id": sender_id}, **self._about(channel, key, kind, row)},
                           subject=cid, time=ms_to_iso(time_ms))

    def inbound_reaction(self, channel: str, key: dict, kind: str, sender_id: str,
                         target_platform: str, emoji: str, removed: bool, time_ms: int) -> None:
        k = self._known(channel, key, kind, sender_id)
        if not k:
            return
        cid, person = k
        row = self.store.message_by_platform(cid, target_platform)
        self.events.append("reaction.removed" if removed else "reaction.added", self.source(channel),
                           {"conversation_id": cid, "message_id": row["id"] if row else None,
                            "emoji": emoji, "person_id": person, "sender": {"id": sender_id},
                            **self._about(channel, key, kind, row)},
                           subject=cid, time=ms_to_iso(time_ms))

    def receipt(self, channel: str, platform_ids: list[str], status: str, time_ms: int) -> None:
        """Delivery / read receipts for our own messages. Status only moves forward."""
        order = {"queued": 0, "sent": 1, "delivered": 2, "read": 3}
        for pid in platform_ids:
            row = self.store.one("SELECT m.* FROM messages m JOIN conversations c ON c.id = m.conversation_id"
                                 " WHERE m.platform_id=? AND m.direction='out' AND c.channel=?", pid, channel)
            if not row or order.get(row["status"], 9) >= order[status]:
                continue
            self.store.set_message(row["id"], status=status)
            self.events.append("message.status", self.source(channel),
                               {"conversation_id": row["conversation_id"], "message_id": row["id"],
                                "status": status, "addressed_to": row["consumer"] or "",   # the gateway's own: admin only
                                "person_id": self.peer_person(row["conversation_id"])},
                               subject=row["conversation_id"], time=ms_to_iso(time_ms))

    # ================================================================ held queue
    def held(self) -> list[dict]:
        return [{"held_id": r["id"], "channel": r["channel"], "sender": r["sender"],
                 "conversation_id": r["conversation_id"], "time": r["platform_time"]}
                for r in self.store.q("SELECT * FROM held ORDER BY created")]

    def approve(self, held_id: str) -> int:
        row = self.store.one("SELECT * FROM held WHERE id=?", held_id)
        if not row:
            raise ApiError(404, "unknown_held", held_id)
        self.store.x("INSERT OR IGNORE INTO approved VALUES (?,?)", row["channel"], row["sender"])
        released = self.store.q("SELECT * FROM held WHERE channel=? AND sender=? ORDER BY created",
                                row["channel"], row["sender"])
        for r in released:
            data = json.loads(r["data"])
            if r["event_type"] == "message.received":
                self._record(data, r["platform_time"])
            self.events.append(r["event_type"], self.source(r["channel"]), data,
                               subject=r["conversation_id"], time=r["platform_time"])
            self.store.x("DELETE FROM held WHERE id=?", r["id"])
        return len(released)

    def discard(self, held_id: str) -> None:
        if not self.store.x("DELETE FROM held WHERE id=?", held_id).rowcount:
            raise ApiError(404, "unknown_held", held_id)

    # ================================================================ outbound
    def adapter(self, channel: str) -> MessagingAdapter:
        a = self.messaging.get(channel)
        if not a:
            raise ApiError(422, "unknown_channel", f"no messaging adapter {channel!r}")
        return a

    def resolve_target(self, to: dict) -> tuple[str, str, dict]:
        """`to` -> (channel, conversation_id, platform key). Replies use the conversation;
        a person_id is only for conversations the agent starts itself."""
        if "conversation_id" in to:
            row = self.store.conversation_row(to["conversation_id"])
            if not row:
                raise ApiError(404, "unknown_conversation", to["conversation_id"])
            return row["channel"], row["id"], json.loads(row["platform_key"])
        if "person_id" in to:
            addrs = self.identity.addresses(to["person_id"])
            prefer = [to["channel"]] if to.get("channel") else list(MESSAGING)
            for ch in prefer:
                usable = [a for a in addrs.get(ch) or [] if not self.opted_out(ch, a)]
                if ch in self.messaging and usable:
                    return (ch, *self._direct(ch, usable))
            raise ApiError(422, "no_route", f"no reachable channel for {to['person_id']}")
        if "conversation" in to:
            c = self.cfg.conversations.get(to["conversation"])
            if not c:
                raise ApiError(404, "unknown_conversation", str(to["conversation"]))
            key = {GROUP_KEY.get(c.channel, "group"): c.key}
            self.adapter(c.channel)
            return c.channel, self.store.conversation(c.channel, key, "group"), key
        if "channel" in to and "address" in to:
            ch = to["channel"]
            self.adapter(ch)
            person = self.identity.lookup(ch, to["address"])
            others = self.identity.addresses(person).get(ch) or [] if person else []
            return (ch, *self._direct(ch, [to["address"], *others]))
        raise ApiError(422, "bad_target", "to needs conversation_id, conversation, person_id, or channel+address")

    def _direct(self, channel: str, addresses: list[str]) -> tuple[str, dict]:
        """The direct conversation with whoever owns these addresses: one that already exists under
        any of them, else a new one under the first. Signal keys an inbound DM by ACI while a person
        or caller may give a number, and two conversations for one chat would split its routing."""
        adapter = self.messaging[channel]
        # An account id before a number: a conversation keyed by the account follows the person
        addresses = sorted(addresses, key=lambda a: not is_account(a))
        keys = [adapter.direct_key(a) for a in addresses]
        for key in keys:
            cid = self.store.alias(channel, self._peer(key)) or self.store.find_conversation(channel, key)
            if cid:
                return cid, self.store.platform_key(cid)
        cid = self.store.conversation(channel, keys[0], "direct")
        for key in keys[1:]:
            self.store.set_alias(channel, self._peer(key), cid)      # their reply, by ACI, lands here
        # The stored key, not keys[0]: a DM re-keyed to an account keeps its id, and sending (and
        # the opt-out check) must go by the account, not the number it was started under
        return cid, self.store.platform_key(cid)

    def conv_id(self, channel: str, key: dict, kind: str) -> str:
        """A conversation's id; a direct one known under another of the peer's addresses keeps it."""
        if kind == "direct":
            cid = self.store.alias(channel, self._peer(key) or "")
            if cid:
                return cid
        return self.store.conversation(channel, key, kind)

    def _peer(self, key: dict) -> str | None:
        return key.get("peer") or key.get("user")

    def _check_parts(self, channel: str, adapter: MessagingAdapter, parts: list[dict]) -> None:
        if not parts:
            raise ApiError(422, "empty", "parts is empty")
        caps = adapter.capabilities

        def need(cap: str, what: str) -> None:
            if not caps.get(cap):
                raise ApiError(422, "unsupported", f"{channel} does not support {what}")

        polls = [p for p in parts if p.get("type") == "poll"]
        if polls and len(parts) != 1:
            raise ApiError(422, "bad_parts", "a poll is sent on its own, as the only part")
        if sum(p.get("type") == "sticker" for p in parts) > 1 or sum(p.get("type") == "link_preview" for p in parts) > 1:
            raise ApiError(422, "bad_parts", "at most one sticker and one link_preview per message")
        for p in parts:
            t = p.get("type")
            if t == "file" and not self.store.file(p.get("attachment_id") or ""):
                raise ApiError(422, "unknown_attachment", str(p.get("attachment_id")))
            if t == "file" and p.get("view_once"):
                need("view_once", "view-once media")
            if t == "sticker":
                need("stickers", "stickers")
                if not isinstance(p.get("pack_id"), str) or not str(p.get("sticker_id", "")).isdigit():
                    raise ApiError(422, "bad_sticker", "a sticker needs pack_id and a numeric sticker_id")
            if t == "link_preview":
                need("link_previews", "link previews")
                url = p.get("url")
                texts = " ".join(x.get("text", "") for x in parts if x.get("type") == "text")
                if not isinstance(url, str) or not url.startswith(("https://", "http://")) or url not in texts:
                    raise ApiError(422, "bad_preview", "a link_preview needs an http(s) url that appears in the text")
            if t == "poll":
                need("polls", "polls")
                opts = p.get("options")
                if (not isinstance(p.get("question"), str) or not p["question"].strip()
                        or not isinstance(opts, list) or not 2 <= len(opts) <= 10
                        or not all(isinstance(o, str) and o.strip() for o in opts)):
                    raise ApiError(422, "bad_poll", "a poll needs a question and 2 to 10 non-empty options")
            if p.get("type") == "blocks":
                if not adapter.capabilities.get("blocks"):
                    raise ApiError(422, "unsupported", f"{channel} does not support blocks")
                if not isinstance(p.get("blocks"), list) or not p["blocks"]:
                    raise ApiError(422, "bad_blocks", "a blocks part needs a non-empty blocks list")

    @staticmethod
    def _log_failed(what: str, e: Exception) -> None:
        """Why a platform call failed: a 503 tells the caller only the class. An error that is
        neither a refusal nor an outage (OSError: connection errors, timeouts) may be a bug, so it
        comes with its traceback."""
        known = isinstance(e, (PermanentError, OSError))
        why = f"{type(e).__name__}: {e}" if known else "".join(traceback.format_exception(e))
        log.warning("%s failed: %s", what, scrub.ids(why))

    def _platform_error(self, what: str, e: Exception) -> ApiError:
        """A history or typing call that failed, logged, as the API's answer."""
        if isinstance(e, Unsupported):                            # the channel cannot do it: nothing failed
            retval = ApiError(422, "unsupported", str(e))
        else:
            self._log_failed(what, e)
            if isinstance(e, NotMember):
                retval = ApiError(409, "not_member", str(e))
            elif isinstance(e, PermanentError):
                retval = ApiError(403, "forbidden", str(e))
            else:
                retval = ApiError(503, "unavailable", type(e).__name__)
        return retval

    async def history(self, cid: str, thread: str | None, limit: int, consumer: str | None = None,
                      unaddressed: bool = False, before: str | None = None,
                      since: str | None = None) -> list[dict]:
        """Recent messages of a conversation (or one thread), straight from the platform."""
        row = self.store.conversation_row(cid)
        if not row:
            raise ApiError(404, "unknown_conversation", cid)
        self.check_scope(consumer, row["channel"], json.loads(row["platform_key"]), row["kind"])
        adapter = self.adapter(row["channel"])
        if not adapter.capabilities.get("history"):
            return self._recorded_history(row, limit, unaddressed, before, since)
        if before or since:
            raise ApiError(422, "unsupported", "before and since are for recorded history (Signal) only")
        thread_pid = None
        if thread:
            m = self.store.message(thread)
            if not m or m["conversation_id"] != cid:
                raise ApiError(422, "bad_thread", "thread must be a message in this conversation")
            thread_pid = m["thread_platform_id"] or m["platform_id"]
        try:
            items = await adapter.history(json.loads(row["platform_key"]), thread_pid, limit,
                                          **({"consumer": consumer} if adapter.per_consumer else {}))
        except Exception as e:
            raise self._platform_error(f"{row['channel']} history of {cid}", e)
        for it in items:
            known = self.store.message_by_platform(cid, it["platform_id"])
            it["message_id"] = known["id"] if known else None
            self._stored_files(it, known)
            if it["sender"].get("kind") == "self":                # which consumer sent it, as on Signal
                it["sender"]["consumer"] = known["consumer"] if known else None
            it["person_id"] = self.identity.lookup(row["channel"], it["sender"].get("id"))
        return items

    def _stored_files(self, item: dict, known) -> None:
        """A platform-history item's file parts come without an attachment id: fill each from the
        copy the gateway stored when the message was delivered, so a consumer can fetch it again.
        Only when the stored ids line up with the item's file parts; a file the gateway did not
        fetch, or no longer has, stays missing."""
        files = [p for p in item.get("parts") or [] if p.get("type") == "file"]
        ids = json.loads(known["files"]) if known and known["files"] else []
        if not ids or len(ids) != len(files):
            return
        for p, aid in zip(files, ids):
            f = self.store.file(aid) if aid and not p.get("attachment_id") else None
            if f:
                p.update(attachment_id=aid, content_type=f["content_type"] or p.get("content_type"),
                         filename=f["filename"] or p.get("filename"), size=f["size"], sha256=f["sha256"])
                p.pop("missing", None)

    def _recorded_history(self, conv, limit: int, unaddressed: bool = False, before: str | None = None,
                          since: str | None = None) -> list[dict]:
        """History the gateway kept itself, for platforms without a history API (Signal): what it
        received from senders it let through and what it sent, since it started recording.

        `unaddressed`: also the group messages that addressed no one, as `{"unaddressed": true,
        "time", "sender": {"kind", "agent"}}` with no words and no sender id, so a consumer can
        tell whether a person spoke since its last answer.

        `before`: a message_id in this conversation; only messages older than it, to page back
        (pass the oldest message_id of the previous page). `since`: an ISO 8601 time (no offset
        means UTC); only messages sent at or after it, by the message's own `time` (a Signal
        message can arrive hours late), so a day's history is one call that stops there."""
        bounds, args = "", []
        if before:
            m = self.store.one("SELECT created, rowid FROM messages WHERE id=? AND conversation_id=?",
                               before, conv["id"])
            if not m:
                raise ApiError(422, "bad_before", "before must be a message_id in this conversation")
            # rowid breaks ties on `created`, so no row is skipped between pages
            bounds += " AND (created < ? OR (created = ? AND rowid < ?))"
            args += [m["created"], m["created"], m["rowid"]]
        if since:
            try:
                t = datetime.fromisoformat(since)
                # whole milliseconds, rounded up, so the cutoff never moves earlier
                t = (t if t.tzinfo else t.replace(tzinfo=timezone.utc)).astimezone(timezone.utc)
                if t.microsecond % 1000:          # exact: datetime arithmetic, no floats
                    t += timedelta(microseconds=1000 - t.microsecond % 1000)
                cutoff = t.isoformat(timespec="milliseconds").replace("+00:00", "Z")
            except (ValueError, OverflowError, OSError):
                raise ApiError(422, "bad_since", "since must be an ISO 8601 time")
            # `time` is ms_to_iso text (this format), so it compares as a string; rows from before the column
            # was kept fall back to the record time in the same format
            bounds += " AND COALESCE(time, strftime('%Y-%m-%dT%H:%M:%fZ', created, 'unixepoch')) >= ?"
            args.append(cutoff)
        adapter = self.adapter(conv["channel"])
        me = getattr(adapter, "me", adapter.account)                # the ACI, as in events and platform ids
        extra = " OR (direction='in' AND status='unaddressed')" if unaddressed else ""
        rows = self.store.q("SELECT * FROM messages WHERE conversation_id=? AND ((parts IS NOT NULL"
                            " AND (direction='in' OR platform_id IS NOT NULL))" + extra + ")"  # ours, once sent
                            + bounds + " ORDER BY created DESC, rowid DESC LIMIT ?",
                            conv["id"], *args, max(1, min(int(limit), 200)))
        out = []
        for r in reversed(rows):
            if r["parts"] is None:                                  # unaddressed: that, when, and what kind
                out.append({"unaddressed": True, "message_id": r["id"], "time": r["time"],
                            "sender": json.loads(r["sender"] or "{}")})
                continue
            sender = (json.loads(r["sender"]) if r["sender"]
                      else {"id": me, "kind": "self", "consumer": r["consumer"]})
            # `mentions` sits beside `parts`, the same shape and the same place
            # as on the live event, so a consumer renders a recorded message
            # with the code it already uses for a live one. NULL (a row from
            # before mentions were recorded, or one of ours, whose mentions are
            # in its parts) reads as null, not [], so "none recorded" is not
            # mistaken for "nobody named".
            out.append({"platform_id": r["platform_id"], "thread": None, "message_id": r["id"],
                        "time": r["time"], "sender": sender, "parts": json.loads(r["parts"]),
                        "mentions": None if r["mentions"] is None else json.loads(r["mentions"]),
                        "person_id": self.identity.lookup(conv["channel"], sender.get("id"),
                                                          sender.get("number")) if r["sender"] else None})
        return out

    def _record(self, data: dict, at: str) -> None:
        """Keep a delivered message's content for history on platforms without a history API.
        Only what reached a consumer as an event: no held senders, no unaddressed group chatter.

        Mentions are recorded with the parts, and not because they are nice to
        have. On Signal a mention is not in the text: the body carries one
        U+FFFC per mention and the names live beside it, in `start`/`length`/
        `id`. Keeping the body without them stores a sentence with holes in it,
        and a consumer reading that back has no way to tell a mention it could
        not resolve from a user who typed the placeholder. Observed: a message
        naming two people came back from history as "help @someone and
        @someone", and the model answered that nobody had been named."""
        a = self.messaging.get(data["channel"])
        if a is None:
            return
        if a.capabilities.get("history"):                        # the platform keeps it, but not our copy
            files = [p.get("attachment_id") for p in data["parts"] if p.get("type") == "file"]
            if any(files):                                        # so history can hand out the stored file
                self.store.set_message(data["message_id"], files=json.dumps(files))
            return
        self.store.set_message(data["message_id"], sender=json.dumps(data["sender"]),
                               parts=json.dumps(data["parts"]), time=at,
                               mentions=json.dumps(data.get("mentions") or []))

    def peer_person(self, cid: str) -> str | None:
        """The person on the other end of a direct conversation, if gateway.yaml names them."""
        row = self.store.conversation_row(cid)
        if not row or row["kind"] != "direct":
            return None
        return self.identity.lookup(row["channel"], self._peer(json.loads(row["platform_key"])))

    def _check_text(self, adapter: MessagingAdapter, parts: list[dict]) -> None:
        """Style ranges and the length limit, both in UTF-16 code units. The gateway neither renders
        Markdown nor splits: the consumer sends final text and owns splitting."""
        texts = [p for p in parts if p.get("type") == "text"]
        for p in texts:
            if not isinstance(p.get("text"), str):
                raise ApiError(422, "bad_text", "a text part needs a string text")
            try:
                p["text"].encode("utf-16-le")
            except UnicodeEncodeError:
                raise ApiError(422, "bad_text", "text holds an unpaired surrogate (a broken character)")
            if p.get("styles") and not adapter.capabilities.get("styles"):
                raise ApiError(422, "unsupported", f"{adapter.name} does not support styles")
            if not isinstance(p.get("styles") or [], list):
                raise ApiError(422, "bad_styles", "styles must be a list")
            for st in p.get("styles") or []:
                if (not isinstance(st, dict) or st.get("style") not in STYLES
                        or type(st.get("start")) is not int or type(st.get("length")) is not int
                        or st["start"] < 0 or st["length"] < 1 or st["start"] + st["length"] > units(p.get("text", ""))):
                    raise ApiError(422, "bad_styles", f"styles need start/length within the text and style in {sorted(STYLES)}")
            if p.get("mentions") and not adapter.capabilities.get("mentions"):
                raise ApiError(422, "unsupported", f"{adapter.name} does not support mentions")
            if not isinstance(p.get("mentions") or [], list):
                raise ApiError(422, "bad_mentions", "mentions must be a list")
            raw = p["text"].encode("utf-16-le")
            for m in p.get("mentions") or []:
                if (not isinstance(m, dict) or type(m.get("start")) is not int or m.get("length") != 1
                        or type(m.get("length")) is not int or not isinstance(m.get("id"), str)
                        or not MENTION_ID.fullmatch(m["id"]) or m["start"] < 0
                        or m["id"].startswith("@") != (adapter.name == "matrix")
                        or raw[2 * m["start"]:2 * m["start"] + 2] != MENTION_MARK):
                    raise ApiError(422, "bad_mentions", "each mention needs an id (Signal: an ACI or +number; "
                                                        "Matrix: @user:server), length 1, "
                                                        "and start at a U+FFFC in the text (UTF-16 code units)")
        # signal-cli measures a body in UTF-8 bytes: past 2000 it cuts the text and attaches the rest
        limit = adapter.capabilities.get("max_text_bytes")
        total = sum(len(p.get("text", "").encode("utf-8")) for p in texts) + max(0, len(texts) - 1)  # joined by \n
        if limit and total > limit:
            raise ApiError(422, "too_long", f"{total} UTF-8 bytes; {adapter.name} takes {limit}. Split before sending.")

    def send_message(self, consumer: str, body: dict) -> dict:
        channel, cid, key = self.resolve_target(body["to"])
        adapter = self.adapter(channel)
        conv = self.store.conversation_row(cid)
        self.check_scope(consumer, channel, key, conv["kind"], "send")
        if conv["kind"] == "direct" and self.opted_out(channel, self._peer(key)):
            raise ApiError(409, "opted_out", "recipient opted out of messages")
        reply = None
        if body.get("reply_to"):
            r = self.store.message(body["reply_to"])
            if not r or r["conversation_id"] != cid:
                raise ApiError(422, "bad_reply_to", "reply_to must be a message in the same conversation")
            reply = {"platform_id": r["platform_id"], "thread": r["thread_platform_id"],
                     "direction": r["direction"]}
        parts = body.get("parts") or []
        self._check_parts(channel, adapter, parts)
        self._check_text(adapter, parts)
        parts = self._labelled(consumer, parts)
        self._check_text(adapter, parts)
        mid = self.store.add_message(cid, "out", None, "queued", consumer=consumer)
        # A poll is kept on any channel: a vote on it is matched against its options
        if not adapter.capabilities.get("history") or any(p.get("type") == "poll" for p in parts):
            self.store.set_message(mid, parts=json.dumps(parts), time=ms_to_iso(time.time() * 1000))
        self.outbox.enqueue(mid, channel, cid, "send", {"key": key, "parts": parts, "reply_to": reply})
        self.events.append("message.status", self.source(channel),
                           {"conversation_id": cid, "message_id": mid, "status": "queued",
                            "addressed_to": consumer if consumer is not None else "",  # the gateway's own: admin only
                            "person_id": self.peer_person(cid)}, subject=cid)
        return {"message_id": mid, "conversation_id": cid, "channel": channel, "status": "queued"}

    async def post(self, consumer: str, body: dict) -> dict:
        """Files posted into a closed group from the gateway account, addressed to named agents
        (POST /v1/posts, voitta-post). An agent on another account is @-mentioned. A consumer of
        this gateway never sees the account's own posts, so each one named gets the post as its own
        `message.received`, under the post's message_id, from a sender of kind "tool"."""
        from .post import PostError, check_title, compose, resolve
        pc = self.cfg.post
        if consumer not in pc.consumers:
            raise ApiError(403, "not_a_poster", f"{consumer} is not listed under post.consumers")
        label = body.get("group")
        if label not in pc.groups:
            raise ApiError(403, "group_not_allowed", f"{label!r} is not listed under post.groups")
        names, aids = body.get("to"), body.get("attachments")
        if not isinstance(names, list) or not names or not all(isinstance(n, str) for n in names):
            raise ApiError(422, "bad_to", "to is a non-empty list of agent names")
        if not isinstance(aids, list) or not aids or not all(isinstance(a, str) for a in aids):
            raise ApiError(422, "bad_attachments", "attachments is a non-empty list of attachment ids")
        files = [self.store.file(a) for a in aids]
        if not all(files):
            raise ApiError(422, "unknown_attachment", "an attachment id is unknown")
        try:
            mentions, consumers = resolve(self.cfg, label, names)
            text = compose(mentions, [w for _, w in consumers], check_title(body.get("title") or ""))
        except PostError as e:
            raise ApiError(422, "bad_post", str(e))
        try:
            info = await self._group_info(label)
        except NotMember as e:
            raise ApiError(409, "not_member", str(e))
        except Exception as e:
            self._forget_openness(label)
            self._log_failed(f"reading group {label}", e)
            raise ApiError(503, "unavailable", type(e).__name__)
        if info["open"]:
            raise ApiError(409, "group_open", "refused, the group is not closed: " + "; ".join(info["open"]))
        conv = self.cfg.conversations[label]
        sent = self.send_message(None, {"to": {"conversation": label},
                                        "parts": [text] + [{"type": "file", "attachment_id": a} for a in aids]})
        mid, cid = sent["message_id"], sent["conversation_id"]
        self.store.set_message(mid, consumer=consumer)            # history shows who posted it
        # Agents see neutral file names: whatever the uploader called a file is not theirs to read
        parts = [dict(text)] + [{"type": "file", "attachment_id": f["id"], "content_type": f["content_type"],
                                 "filename": f"{i}{mimetypes.guess_extension(f['content_type'] or '') or ''}",
                                 "size": f["size"]} for i, f in enumerate(files, 1)]
        for name, _ in consumers:
            self.events.append("message.received", self.source(conv.channel), {
                "message_id": mid, "conversation_id": cid, "channel": conv.channel,
                "conversation_kind": "group", "sender": {"kind": "tool", "id": consumer, "name": consumer},
                "person_id": None, "parts": parts, "reply_to": None, "thread": None, "addressed": True,
                "conversation": label, "addressed_to": name}, subject=cid)
        return {**sent, "group": label, "mentioned": len(mentions), "delivered_to": [n for n, _ in consumers]}

    def _labelled(self, consumer: str | None, parts: list[dict]) -> list[dict]:
        """Prefix the consumer's label, so people in a shared conversation can tell agents apart."""
        c = self.cfg.consumers.get(consumer or "")
        if not c or not c.label:
            return parts
        parts = [dict(p) for p in parts]
        for p in parts:
            if p.get("type") == "text":
                prefix = f"{c.label}: "
                p["text"] = prefix + p.get("text", "")
                for k in ("styles", "mentions"):
                    if p.get(k):
                        p[k] = [{**r, "start": r.get("start", 0) + units(prefix)} for r in p[k]]
                return parts
        return [{"type": "text", "text": f"{c.label}:"}] + parts

    def message_op(self, mid: str, op: str, payload: dict, consumer: str | None = None) -> dict:
        row = self.store.message(mid)
        if not row:
            raise ApiError(404, "unknown_message", mid)
        conv = self.store.conversation_row(row["conversation_id"])
        self.check_scope(consumer, conv["channel"], json.loads(conv["platform_key"]), conv["kind"])
        c = self.cfg.consumers.get(consumer or "")
        if (op in ("edit", "delete") and self.shared_on(conv["channel"]) and c is not None and "admin" not in c.scopes
                and row["consumer"] != consumer):
            raise ApiError(403, "not_yours", "only the consumer that sent a message can edit or delete it")
        adapter = self.adapter(conv["channel"])
        cap = {"edit": "edit", "delete": "delete", "react": "reactions"}[op]
        if not adapter.capabilities.get(cap):
            raise ApiError(422, "unsupported", f"{conv['channel']} does not support {cap}")
        if op in ("edit", "delete") and row["direction"] != "out":
            raise ApiError(422, "not_ours", "only the gateway's own messages can be edited or deleted")
        if not row["platform_id"]:
            raise ApiError(409, "not_sent_yet", "message has no platform id yet")
        if row["status"] == "deleted":
            raise ApiError(409, "deleted", "that message was deleted")
        if op == "edit":
            if any(p.get("type") == "file" for p in payload.get("parts") or []):
                raise ApiError(422, "bad_parts", "an edit cannot add files; send them as a new message")
            self._check_parts(conv["channel"], adapter, payload.get("parts") or [])
            self._check_text(adapter, payload.get("parts") or [])
            payload = {**payload, "parts": self._labelled(row["consumer"], payload.get("parts") or [])}
            self._check_text(adapter, payload["parts"])
        payload = {**payload, "key": json.loads(conv["platform_key"]), "consumer": consumer, "message_id": mid,
                   "target": {"platform_id": row["platform_id"], "direction": row["direction"]}}
        opid = new_id("op")
        self.outbox.enqueue(opid, conv["channel"], conv["id"], op, payload)
        return {"op_id": opid, "message_id": mid, "status": "queued"}

    # ================================================================ conversation actions (Signal)
    ACTIONS = {"poll_vote": "polls", "poll_end": "polls", "pin": "pins", "unpin": "pins"}

    def message_action(self, mid: str, op: str, payload: dict, consumer: str | None = None) -> dict:
        """Poll votes and ends, pins: actions on an earlier message, queued like edits and reactions."""
        row = self.store.message(mid)
        if not row:
            raise ApiError(404, "unknown_message", mid)
        conv = self.store.conversation_row(row["conversation_id"])
        self.check_scope(consumer, conv["channel"], json.loads(conv["platform_key"]), conv["kind"], "send")
        adapter = self.adapter(conv["channel"])
        if not adapter.capabilities.get(self.ACTIONS[op]):
            raise ApiError(422, "unsupported", f"{conv['channel']} does not support {self.ACTIONS[op]}")
        if not row["platform_id"]:
            raise ApiError(409, "not_sent_yet", "message has no platform id yet")
        if row["status"] == "deleted":
            raise ApiError(409, "deleted", "that message was deleted")
        if op in ("poll_vote", "poll_end"):
            parts = json.loads(row["parts"]) if row["parts"] else None
            is_poll = parts is not None and any(p.get("type") == "poll" for p in parts)
            if parts is not None and not is_poll:
                raise ApiError(422, "not_a_poll", "that message is not a poll")
            if op == "poll_end" and row["direction"] != "out":
                raise ApiError(422, "not_ours", "only the poll's creator can end it")
            c = self.cfg.consumers.get(consumer or "")
            if (op == "poll_end" and self.shared_on(conv["channel"]) and c is not None and "admin" not in c.scopes
                    and row["consumer"] != consumer):             # as for an edit or a delete
                raise ApiError(403, "not_yours", "only the consumer that sent a poll can end it")
            if op == "poll_vote":
                opts = payload.get("options")
                if not isinstance(opts, list) or not all(type(o) is int and o >= 0 for o in opts):
                    raise ApiError(422, "bad_vote", "options is a list of option indexes (0-based); [] withdraws")
                n = next((len(p["options"]) for p in parts or [] if p.get("type") == "poll"), None)
                if n is not None and any(o >= n for o in opts):
                    raise ApiError(422, "bad_vote", f"the poll has {n} options")
                # Signal needs each new vote's count to grow; the gateway keeps it per poll
                payload = {**payload, "vote_count": self.store.next_vote(mid)}
        if op == "pin":
            d = payload.get("duration_s", -1)
            if type(d) is not int or (d != -1 and d < 1):
                raise ApiError(422, "bad_duration", "duration_s is seconds (>= 1), or -1 for no end")
        payload = {**payload, "key": json.loads(conv["platform_key"]), "consumer": consumer, "message_id": mid,
                   "act": op, "target": {"platform_id": row["platform_id"], "direction": row["direction"]}}
        opid = new_id("op")
        self.outbox.enqueue(opid, conv["channel"], conv["id"], "act", payload)
        return {"op_id": opid, "message_id": mid, "status": "queued"}

    def set_disappearing(self, cid: str, seconds, consumer: str | None = None) -> dict:
        row = self.store.conversation_row(cid)
        if not row:
            raise ApiError(404, "unknown_conversation", cid)
        key = json.loads(row["platform_key"])
        self.check_scope(consumer, row["channel"], key, row["kind"], "send")
        if not self.adapter(row["channel"]).capabilities.get("disappearing"):
            raise ApiError(422, "unsupported", f"{row['channel']} has no disappearing messages")
        if type(seconds) is not int or seconds < 0 or seconds > 4 * 7 * 24 * 3600:
            raise ApiError(422, "bad_seconds", "seconds is 0 (off) up to 4 weeks")
        opid = new_id("op")
        self.outbox.enqueue(opid, row["channel"], cid, "act", {"key": key, "consumer": consumer,
                                                                 "act": "disappearing", "seconds": seconds})
        return {"op_id": opid, "conversation_id": cid, "status": "queued"}

    # ================================================================ account (admin)
    def _account_adapter(self, channel: str, cap: str) -> MessagingAdapter:
        a = self.adapter(channel)
        if not a.capabilities.get(cap):
            raise ApiError(422, "unsupported", f"{channel} does not support {cap}")
        return a

    def group_invited(self, channel: str, key: dict, name: str | None) -> None:
        """The account was invited to a group: one notice for admins. Nothing else about the group
        is kept, and nothing is joined until an admin accepts and lists it under `conversations`."""
        self.events.append("group.invited", self.source(channel),
                           {"channel": channel, "group": next(iter(key.values())), "name": name,
                            "listed": self.listed(channel, key) is not None, "addressed_to": ""})

    async def typing(self, cid: str, on: bool, consumer: str | None = None) -> None:
        row = self.store.conversation_row(cid)
        if not row:
            raise ApiError(404, "unknown_conversation", cid)
        self.check_scope(consumer, row["channel"], json.loads(row["platform_key"]), row["kind"])
        adapter = self.adapter(row["channel"])
        if not adapter.capabilities.get("typing"):
            raise ApiError(422, "unsupported", f"{row['channel']} has no typing indicator")
        try:
            await adapter.typing(json.loads(row["platform_key"]), on,
                                 **({"consumer": consumer} if adapter.per_consumer else {}))
        except Exception as e:
            raise self._platform_error(f"{row['channel']} typing in {cid}", e)

    AVATAR_MAX = 5 * 1024 * 1024
    AVATAR_TYPES = {b"\x89PNG\r\n\x1a\n": "image/png", b"\xff\xd8\xff": "image/jpeg"}

    async def set_avatar(self, consumer: str, attachment_id: str) -> dict:
        """Make an uploaded PNG or JPEG the profile picture of the gateway's own account on every
        messaging channel that has one (Matrix: the caller's own account). The image is checked
        before any channel is touched. Per channel: set, unchanged, unsupported or failed."""
        f = self.store.file(str(attachment_id or ""))
        if not f:
            raise ApiError(422, "unknown_attachment", "attachment_id is not an uploaded attachment")
        if f["size"] > self.AVATAR_MAX:
            raise ApiError(413, "too_large", f"an avatar is at most {self.AVATAR_MAX // (1024 * 1024)} MB")
        data = Path(f["path"]).read_bytes()
        ctype = next((t for magic, t in self.AVATAR_TYPES.items() if data.startswith(magic)), None)
        if ctype is None:                                 # the bytes decide, not the upload's header
            raise ApiError(415, "not_an_image", "an avatar is a PNG or JPEG image")
        out = {}
        for name, a in self.messaging.items():
            try:
                status = await a.set_avatar(f["path"], data, ctype, f["sha256"],
                                            **({"consumer": consumer} if a.per_consumer else {}))
                out[name] = {"status": status}
            except Unsupported as e:
                out[name] = {"status": "unsupported", "reason": str(e)}
            except Exception as e:                        # noqa: BLE001 -- one channel's failure is its own
                log.warning("avatar on %s failed: %s", name, type(e).__name__)
                out[name] = {"status": "failed", "reason": str(e) or type(e).__name__}
        return {"channels": out}

    def channels(self) -> list[dict]:
        out = []
        for name, a in self.messaging.items():
            out.append({"channel": name, "account": a.account, "messaging": a.capabilities,
                        "calls": self.voice[name].call_capabilities if name in self.voice else None,
                        "up": self.channel_up.get(name, False), "since": self.channel_since.get(name)})
        for name, v in self.voice.items():
            if name not in self.messaging:
                out.append({"channel": name, "account": getattr(v, "account", ""), "messaging": None,
                            "calls": v.call_capabilities, "up": self.channel_up.get(name, False),
                            "since": self.channel_since.get(name)})
        return out

    async def start(self) -> None:
        # Kept, so an embedded gateway's stop() can wait out a startup still in
        # flight instead of stopping an adapter that then finishes starting.
        self.start_tasks = [asyncio.create_task(self._start_adapter(a), name=f"start-{a.name}")
                            for a in list(self.messaging.values())
                            + [v for k, v in self.voice.items() if k not in self.messaging]]
        # With the startup tasks, so an embedded gateway's stop() cancels it too.
        self.start_tasks.append(asyncio.create_task(self._openness_loop(), name="group-openness"))

    async def _start_adapter(self, a) -> None:
        try:
            await a.start(self)
        except Exception as e:
            log.exception("adapter %s failed to start", a.name)
            self.channel_state(a.name, False, f"start failed: {e}")
