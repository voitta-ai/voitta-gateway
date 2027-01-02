"""Matrix: messaging in rooms, end-to-end encrypted, one account per agent.

Matrix is a Signal-shaped channel: an account with one device of its own,
keys on disk, a room's openness readable from its state, text approvals. It
carries Slack-grade features (formatting, mentions, edits, reactions,
threads, history) inside the Signal envelope: text parts with UTF-16
`styles` and U+FFFC `mentions`.

Accounts
    `adapters.matrix.accounts` lists accounts, each owned by one consumer. A
    message that mentions an account, or a direct message to it, goes to its
    owner; the owner's sends go out as that account. One room conversation is
    kept per room however many of our accounts sit in it: every account syncs,
    and an event is handled once (by event id), from whichever copy came first.

Device and keys
    Each account logs in by password once; the access token and device id are
    kept in data_dir/matrix/<account>/session.json and the crypto store beside
    it, so a restart reuses the device and never adds one. With the recovery
    key the device signs itself and restores and feeds the key backup
    (matrix_keys). The sync token is stored, so a restart does not replay
    history; the first sync after a start asks for full state, because the
    library keeps no room state on disk.

Rooms
    Closed by default: only rooms listed under `conversations` produce events,
    and only their invites are accepted. A room that is not listed but has at
    most two members (or is in the account's m.direct) is a direct
    conversation, keyed by the other person, as on Signal.

Library: mindroom-nio (a matrix-nio fork). Upstream matrix-nio 0.26 rejects
room version 12 ids in its sync schema (matrix-nio#546, unmerged) and its SAS
verification against Element regressed (#567, #570). The fork has the v12 fix
and uses vodozemac. Neither has key backup or cross-signing with an existing
identity, hence matrix_keys. docs/channels/matrix.md has the trade-offs.
"""
from __future__ import annotations

import asyncio
import contextlib
import io
import json
import logging
import mimetypes
import re
import time
from collections import OrderedDict
from dataclasses import dataclass, field
from pathlib import Path
from urllib.parse import quote

from ..config import MatrixAccount, MatrixConfig
from .base import Inbound, MessagingAdapter, NotMember, PermanentError, Unsupported
from .matrix_keys import AccountKeys, KeysError
from .matrix_text import permalink, read, render

log = logging.getLogger(__name__)

MAX_DOWNLOAD = 100 * 1024 * 1024                        # inbound file cap, bytes
DEFAULT_UPLOAD_MB = 100                                 # reported when the server states no limit
TEXT_TYPES = {"m.text", "m.notice", "m.emote"}
FILE_TYPES = {"m.image", "m.file", "m.audio", "m.video"}
UNDECRYPTED_MAX = 500                                   # events held per account for a late key
UNDECRYPTED_TTL = 24 * 3600
BACKUP_RETRY_S = 600
ANSWER_S = 8                                            # an API request waits this long: callers often stop at 10
UPLOAD_S = 60                                           # the same for a profile picture's upload, up to 5 MB
REFUSALS = {"M_FORBIDDEN", "M_UNKNOWN_TOKEN", "M_TOO_LARGE", "M_BAD_JSON", "M_NOT_JSON"}    # a retry cannot help
# No sync for this long: down. A blip of 50 s can take 111: a poll of 30, nio's next try at 51, a poll of 30
SILENT_S = 115
SEEN = 5000


def _server(user_id: str) -> str:
    return user_id.split(":", 1)[1]


def _local(user_id: str) -> str:
    return user_id[1:].split(":", 1)[0]


def _error(r) -> Exception:
    """A homeserver's error response as the core expects it: refused for good, or retry."""
    msg = f"matrix {getattr(r, 'message', r)}"
    retval = PermanentError(msg) if getattr(r, "status_code", None) in REFUSALS else ConnectionError(msg)
    return retval


@contextlib.asynccontextmanager
async def _answer_within(seconds: float):
    """Around a homeserver call that an API request or the openness loop waits for. nio repeats a
    call without end while the homeserver is down, hung or throttling. The outbox needs that: it
    holds a send until the homeserver is back. A request needs an answer. Never around the creation
    of a room: the homeserver may finish it after the cut, and the next try creates a second one."""
    try:
        async with asyncio.timeout(seconds):
            yield
    except TimeoutError:
        raise ConnectionError(f"matrix: the homeserver did not answer in {seconds:g} s")


# Polls (MSC3381), under the unstable names Element sends and reads; a vote in the stable
# form (Matrix 1.7) is read too. An option's id is its index, so a vote maps straight back.
POLL_START = "org.matrix.msc3381.poll.start"
POLL_RESPONSE = "org.matrix.msc3381.poll.response"
POLL_END = "org.matrix.msc3381.poll.end"
POLL_RESPONSES = (POLL_RESPONSE, "m.poll.response")
_POLL_IDS = {str(n): n for n in range(10)}               # the ids a poll of at most 10 options gets


def _poll_content(poll: dict) -> dict:
    """A poll's event content, with a numbered list as the text for clients without polls."""
    question, options = poll["question"], list(poll["options"])
    fallback = question + "".join(f"\n{n}. {o}" for n, o in enumerate(options, 1))
    retval = {POLL_START: {"question": {"org.matrix.msc1767.text": question},
                           "kind": "org.matrix.msc3381.poll.disclosed",
                           "max_selections": len(options) if poll.get("multiple", True) else 1,
                           "answers": [{"id": str(n), "org.matrix.msc1767.text": o} for n, o in enumerate(options)]},
              "org.matrix.msc1767.text": fallback, "body": fallback}
    return retval


@dataclass
class Account:
    cfg: MatrixAccount
    password: str
    recovery_key: str | None
    store: Path
    client: object = None                           # nio.AsyncClient
    keys: AccountKeys | None = None
    backup: tuple | None = None                     # (version, PkDecryption)
    backed_up: set = field(default_factory=set)     # own megolm session ids already in the backup
    direct: dict = field(default_factory=dict)      # m.direct: user id -> [room ids]
    task: asyncio.Task | None = None
    ready: asyncio.Event = field(default_factory=asyncio.Event)
    up: bool = False                                # it syncs now, see _report
    upload_mb: float | None = None                  # the homeserver's m.upload.size, in MB
    undecrypted: OrderedDict = field(default_factory=OrderedDict)   # event id -> (room id, MegolmEvent, first seen)
    backup_tried: float = 0.0

    @property
    def user_id(self) -> str:
        return self.cfg.user_id


class MatrixAdapter(MessagingAdapter):
    name = "matrix"
    per_consumer = True

    def __init__(self, cfg: MatrixConfig, secrets, data_dir: Path):
        """`secrets(name)` resolves a *_secret name (Config.secret)."""
        self.cfg = cfg
        self.capabilities = {"text": True, "attachments": True, "reactions": True, "edit": True,
                             "delete": True, "typing": True, "threads": True, "receipts": [],
                             "markdown": False, "styles": True, "mentions": True, "history": True,
                             "polls": True,
                             "max_text_bytes": cfg.max_text_bytes, "max_attachment_mb": DEFAULT_UPLOAD_MB}
        self.accounts: list[Account] = []
        for a in cfg.accounts:
            store = data_dir / "matrix" / a.user_id.lstrip("@").replace(":", "_")
            self.accounts.append(Account(a, secrets(a.password_secret),
                                         secrets(a.recovery_key_secret) if a.recovery_key_secret else None, store))
        self.by_user = {a.user_id: a for a in self.accounts}
        self._new_rooms: set[str] = set()               # created by us, encryption state not synced yet
        self.by_consumer = {a.cfg.consumer: a for a in self.accounts}
        self.account = ",".join(self.by_user)
        self.gw = None
        self.seen: OrderedDict[str, None] = OrderedDict()
        self.sent: OrderedDict[str, str] = OrderedDict()            # event id -> our account that sent it
        self.reactions: OrderedDict[tuple, str] = OrderedDict()     # (room, target, key, account) -> reaction event
        self.reacted: OrderedDict[str, tuple] = OrderedDict()       # reaction event -> (room, target, key, sender)

    # ================================================================ lifecycle
    async def start(self, gw) -> None:
        self.gw = gw
        logging.getLogger("nio").setLevel(max(logging.WARNING, log.getEffectiveLevel()))  # per-event chatter
        for a in self.accounts:
            if a.up:                                     # an embedded gateway, stopped and started again
                self._report(a, False, "started again")
        for a in self.accounts:
            await self._login(a)
            a.task = asyncio.create_task(self._run(a), name=f"matrix-{_local(a.user_id)}")

    async def stop(self) -> None:
        for a in self.accounts:
            if a.task:
                a.task.cancel()
            if a.keys:
                await a.keys.close()
            if a.client:
                await a.client.close()

    async def _login(self, a: Account) -> None:
        from nio import AsyncClient, AsyncClientConfig, LoginResponse
        a.store.mkdir(parents=True, exist_ok=True)
        a.store.chmod(0o700)
        cfg = AsyncClientConfig(store_sync_tokens=True, encryption_enabled=True)
        c = AsyncClient(a.cfg.homeserver, a.user_id, store_path=str(a.store), config=cfg)
        session = a.store / "session.json"
        saved = json.loads(session.read_text()) if session.exists() else {}
        if saved.get("access_token"):
            c.restore_login(a.user_id, saved["device_id"], saved["access_token"])
            who = await c.whoami()
            if getattr(who, "user_id", None) != a.user_id:
                # The token was revoked (logged out elsewhere): log in again ON THE SAME DEVICE, so
                # its keys and verification carry over and no second device appears.
                log.warning("matrix %s: stored token refused; logging in again on device %s",
                            a.user_id, saved["device_id"])
                saved = {"device_id": saved["device_id"]}
                await c.close()
                c = AsyncClient(a.cfg.homeserver, a.user_id, store_path=str(a.store), config=cfg)
        if not saved.get("access_token"):
            if saved.get("device_id"):
                c.device_id = saved["device_id"]          # same device: keys and verification carry over
            r = await c.login(a.password, device_name=a.cfg.device_name)
            if not isinstance(r, LoginResponse):
                raise PermanentError(f"matrix {a.user_id}: login failed: {getattr(r, 'message', r)}")
            session.write_text(json.dumps({"device_id": r.device_id, "access_token": r.access_token}))
            session.chmod(0o600)
            log.info("matrix %s: logged in, device %s", a.user_id, r.device_id)
        a.client = c
        if c.should_upload_keys:
            await c.keys_upload()
        a.keys = AccountKeys(a.cfg.homeserver, a.user_id, c.device_id, c.access_token)
        if a.recovery_key:
            await self._unlock(a)
        else:
            log.warning("matrix %s: no recovery_key_secret: device %s stays unverified and reads only"
                        " what arrives after it was made", a.user_id, c.device_id)
        a.direct = await self._m_direct(a)

    async def _unlock(self, a: Account) -> None:
        try:
            await a.keys.unlock(a.recovery_key)
            if await a.keys.sign_device():
                log.info("matrix %s: device %s signed with the account's self-signing key",
                         a.user_id, a.client.device_id)
            a.backup = await a.keys.backup()
            if a.backup:
                n = await a.keys.restore(a.client.olm, *a.backup)
                log.info("matrix %s: key backup %s: %d room keys restored", a.user_id, a.backup[0], n)
            else:
                log.warning("matrix %s: the account has no key backup; set one up in Element", a.user_id)
        except (KeysError, Exception) as e:              # noqa: BLE001 -- reads go on unverified
            log.warning("matrix %s: recovery key not usable (%s): %s", a.user_id, type(e).__name__, e)

    async def _m_direct(self, a: Account) -> dict:
        try:
            r = await a.keys.http.get(f"/user/{quote(a.user_id)}/account_data/m.direct")
            return r.json() if r.status_code == 200 else {}
        except Exception:                                # noqa: BLE001
            return {}

    def _report(self, a: Account, up: bool, why: str = "") -> None:
        """One account's state. The channel is up while every account syncs."""
        a.up = up
        if not up or all(x.up for x in self.accounts):
            self.gw.channel_state(self.name, up, why and f"{a.user_id}: {why}")

    async def _watched(self, a: Account, call):
        """Await a homeserver call of the sync loop. nio repeats it without end while the homeserver is
        down, hung or throttling, and no error says so: after SILENT_S the account counts as down."""
        late = asyncio.get_running_loop().call_later(SILENT_S, self._report, a, False, f"no sync for {SILENT_S} s")
        if not a.up:
            late.cancel()                                # nothing to turn false, and a first sync may take minutes
        try:
            retval = await call
        finally:
            late.cancel()
        return retval

    async def _run(self, a: Account) -> None:
        """Sync forever. The first sync after a start asks for full state (the library keeps no room
        state on disk) from the stored token, so its timeline holds only what is new. With no stored
        token at all (the very first start) the timeline is the room's recent past: not delivered."""
        from nio import SyncResponse
        c = a.client
        self._load_held(a)
        first, fresh, backoff = True, c.next_batch is None, 2.0
        media_checked = False
        while True:
            try:
                r = await self._watched(a, c.sync(timeout=0 if first else 30000, full_state=first))
                if not isinstance(r, SyncResponse):
                    raise ConnectionError(getattr(r, "message", str(r)))
                if c.should_upload_keys:
                    await self._watched(a, c.keys_upload())
                if c.should_query_keys:
                    await self._watched(a, c.keys_query())
                await self._watched(a, c.send_to_device_messages())
                if not media_checked:                   # at start and after each reconnect
                    media_checked = True
                    await self._media_config(a)
                if first:
                    first = False
                    await self._join_listed(a)
                a.ready.set()                           # also when a join above failed: sends wait for it
                self._report(a, True)
                await self._handle(a, r, deliver=not fresh)
                fresh = False
                await self._retry_undecrypted(a)
                await self._feed_backup(a)
                backoff = 2.0
            except asyncio.CancelledError:
                raise
            except Exception as e:                       # noqa: BLE001 -- keep syncing
                log.warning("matrix %s: sync failed (%s); retrying in %.0f s", a.user_id, type(e).__name__, backoff)
                self._report(a, False, type(e).__name__)
                media_checked = False
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 300)

    async def _media_config(self, a: Account) -> None:
        """The homeserver's upload limit (m.upload.size, from /media/config), reported as
        max_attachment_mb: the smallest across accounts, DEFAULT_UPLOAD_MB when none states one."""
        try:
            r = await a.keys.http.get(a.cfg.homeserver.rstrip("/") + "/_matrix/client/v1/media/config")
            size = r.json().get("m.upload.size") if r.status_code == 200 else None
            a.upload_mb = round(size / (1024 * 1024), 1) if isinstance(size, int) and size > 0 else None
        except Exception as e:                           # noqa: BLE001 -- keep the last known value
            log.warning("matrix %s: media config unreadable (%s)", a.user_id, type(e).__name__)
            return
        known = [x.upload_mb for x in self.accounts if x.upload_mb]
        self.capabilities["max_attachment_mb"] = min(known) if known else DEFAULT_UPLOAD_MB
        log.info("matrix %s: upload limit %s MB", a.user_id, a.upload_mb or f"not stated ({DEFAULT_UPLOAD_MB} assumed)")

    async def _download(self, a: Account, url: str, declared: int) -> bytes:
        """Stream an mxc:// download, stopping past the declared size or MAX_DOWNLOAD."""
        server, _, media = url.removeprefix("mxc://").partition("/")
        if not server or not media:
            raise ValueError("not an mxc url")
        limit = min(declared, MAX_DOWNLOAD)
        src = (a.cfg.homeserver.rstrip("/") + "/_matrix/client/v1/media/download/"
               + quote(server, safe="") + "/" + quote(media, safe=""))
        buf = bytearray()
        async with a.keys.http.stream("GET", src, params={"allow_redirect": "true"},
                                      follow_redirects=True) as r:
            r.raise_for_status()
            async for chunk in r.aiter_bytes(64 * 1024):
                buf.extend(chunk)
                if len(buf) > limit:
                    raise OverflowError(f"past {'its declared size' if limit == declared else 'the cap'} "
                                        f"({limit} bytes)")
        return bytes(buf)

    async def _feed_backup(self, a: Account) -> None:
        """Back up the room keys of this device's own outbound sessions, so a reinstall reads them."""
        if not a.backup or not a.client.olm:
            return
        me = a.client.olm.account.identity_keys["curve25519"]
        new = [s for s in a.client.olm.inbound_group_store if s.sender_key == me and s.id not in a.backed_up]
        if not new:
            return
        try:
            await a.keys.upload(a.client.olm, *a.backup, new)
            a.backed_up.update(s.id for s in new)
        except Exception as e:                           # noqa: BLE001 -- retried next sync
            log.warning("matrix %s: key backup upload failed: %s", a.user_id, type(e).__name__)

    # ================================================================ inbound
    def _first(self, event_id: str) -> bool:
        if event_id in self.seen:
            return False
        self.seen[event_id] = None
        if len(self.seen) > SEEN:
            self.seen.popitem(last=False)
        return True

    async def _handle(self, a: Account, r, deliver: bool) -> None:
        for rid, info in r.rooms.invite.items():
            await self._invite(a, rid, info)
        for rid, room in r.rooms.join.items():
            for ev in room.timeline.events:
                if not deliver:
                    self._first(getattr(ev, "event_id", "") or "")
                    continue
                try:
                    await self._event(a, rid, ev)
                except Exception:                        # noqa: BLE001 -- one bad event must not stop sync
                    log.exception("matrix %s: event %s in %s failed", a.user_id, getattr(ev, "event_id", "?"), rid)

    async def _join_listed(self, a: Account) -> None:
        """Join the listed rooms this account is invited to but not in. A sync from a stored token
        does not repeat an invite that arrived before the room was listed; a join does the job,
        and fails harmlessly where the account has no invite."""
        from nio import JoinResponse
        for label, conv in self.gw.cfg.conversations.items():
            if conv.channel != self.name or conv.key in a.client.rooms:
                continue
            r = await a.client.join(conv.key)
            if isinstance(r, JoinResponse):
                log.info("matrix %s: joined listed room %s", a.user_id, label)

    async def _invite(self, a: Account, rid: str, info) -> None:
        if self.gw.listed(self.name, {"room": rid}):
            r = await self._watched(a, a.client.join(rid))
            log.info("matrix %s: joined listed room %s (%s)", a.user_id, rid, type(r).__name__)
            return
        if not self.cfg.accept_direct_invites:
            return                                       # closed by default: unlisted invites are ignored
        inviter, direct = None, False
        for ev in getattr(info, "invite_state", []) or []:
            src = getattr(ev, "source", {}) or {}
            if src.get("type") == "m.room.member" and src.get("state_key") == a.user_id:
                inviter, direct = src.get("sender"), bool((src.get("content") or {}).get("is_direct"))
        person = self.gw.identity.lookup(self.name, inviter) if inviter else None
        if direct and inviter and self.gw.allowed(self.name, inviter, person):
            await self._watched(a, a.client.join(rid))
            a.direct.setdefault(inviter, []).append(rid)
            log.info("matrix %s: joined direct chat from %s", a.user_id, inviter)

    def _conv(self, a: Account, rid: str, sender: str) -> tuple[dict, str, str | None]:
        """(key, kind, peer) for a room as seen by account `a`. Direct only while the room holds
        the account and one other person (joined or invited): m.direct can outlive a chat that
        grew, and a grown chat is an unlisted group, which is not delivered."""
        if self.gw.listed(self.name, {"room": rid}):
            return {"room": rid}, "group", None
        room = a.client.rooms.get(rid)
        others = {u for u in (room.users if room else {}) if u != a.user_id}
        dm_peer = next((u for u, rooms in a.direct.items() if rid in rooms), None)
        peer = dm_peer or (next(iter(others)) if len(others) == 1 else None)
        if room and peer and others == {peer}:
            return {"user": peer}, "direct", peer
        return {"room": rid}, "group", None

    def _our_poll(self, key: dict, kind: str, event_id: str) -> bool:
        """Whether an event is a poll this gateway sent into that conversation."""
        row = self.gw.store.message_by_platform(self.gw.conv_id(self.name, key, kind), event_id)
        return (row is not None and row["direction"] == "out"
                and any(p.get("type") == "poll" for p in json.loads(row["parts"] or "[]")))

    async def _decrypt(self, a: Account, rid: str, ev):
        """An event the sync could not decrypt: try the key backup for it once."""
        from nio import MegolmEvent
        if not isinstance(ev, MegolmEvent) or not a.backup:
            return ev
        try:
            await a.keys.restore(a.client.olm, *a.backup, room_id=rid)
            out = a.client.decrypt_event(ev)
            return out if not isinstance(out, MegolmEvent) else ev
        except Exception:                                # noqa: BLE001
            return ev

    async def _hold(self, a: Account, rid: str, ev) -> None:
        """An event no key decrypts yet: say so, ask our other devices and the sender's for the key,
        and keep it so it is delivered when the key arrives (by key forward or in the backup)."""
        from nio.exceptions import LocalProtocolError
        if ev.event_id in a.undecrypted:
            return
        log.warning("matrix %s: could not decrypt %s in %s from %s (device %s, session %s); key requested, "
                    "held for %d h", a.user_id, ev.event_id, rid, ev.sender, ev.device_id, ev.session_id,
                    UNDECRYPTED_TTL // 3600)
        a.undecrypted[ev.event_id] = (rid, ev, time.time())
        while len(a.undecrypted) > UNDECRYPTED_MAX:
            a.undecrypted.popitem(last=False)
        self._save_held(a)
        if not getattr(ev, "room_id", None):
            ev.room_id = rid
        try:
            await self._watched(a, a.client.request_room_key(ev))
        except LocalProtocolError:
            pass                                         # already asked for this session
        except Exception as e:                           # noqa: BLE001 -- the hold still retries the backup
            log.warning("matrix %s: key request for %s failed: %s", a.user_id, ev.event_id, type(e).__name__)

    async def _retry_undecrypted(self, a: Account) -> None:
        """After each sync: decrypt held events whose key arrived, and look in the backup again
        every BACKUP_RETRY_S. Decrypted events go through as if they had just arrived."""
        from nio import MegolmEvent
        if not a.undecrypted:
            return
        now = time.time()
        if a.backup and now - a.backup_tried >= BACKUP_RETRY_S:
            a.backup_tried = now
            for rid in {rid for rid, _, _ in a.undecrypted.values()}:
                try:
                    await a.keys.restore(a.client.olm, *a.backup, room_id=rid)
                except Exception as e:                   # noqa: BLE001
                    log.warning("matrix %s: backup lookup failed: %s", a.user_id, type(e).__name__)
        for eid, (rid, ev, seen) in list(a.undecrypted.items()):
            try:
                out = a.client.decrypt_event(ev)
            except Exception:                            # noqa: BLE001 -- still no key
                out = ev
            if not isinstance(out, MegolmEvent):
                log.info("matrix %s: decrypted %s in %s late (%.0f s)", a.user_id, eid, rid, now - seen)
                await self._event(a, rid, out)
                del a.undecrypted[eid]
                self._save_held(a)
            elif now - seen > UNDECRYPTED_TTL:
                del a.undecrypted[eid]
                self._save_held(a)
                log.warning("matrix %s: gave up on %s in %s: no key in %d h", a.user_id, eid, rid,
                            UNDECRYPTED_TTL // 3600)

    @staticmethod
    def _save_held(a: Account) -> None:
        """Held events survive a restart: the sync token already moved past them."""
        path = a.store / "undecrypted.json"
        tmp = path.with_suffix(".tmp")
        tmp.write_text(json.dumps([{"room": rid, "source": ev.source, "seen": seen}
                                   for rid, ev, seen in a.undecrypted.values()]))
        tmp.chmod(0o600)
        tmp.replace(path)

    @staticmethod
    def _load_held(a: Account) -> None:
        from nio import MegolmEvent
        path = a.store / "undecrypted.json"
        if not path.exists():
            return
        try:
            for row in json.loads(path.read_text()):
                ev = MegolmEvent.from_dict(row["source"])
                if isinstance(ev, MegolmEvent):
                    ev.room_id = row["room"]
                    a.undecrypted[ev.event_id] = (row["room"], ev, row["seen"])
        except Exception as e:                           # noqa: BLE001 -- a bad file must not stop login
            log.warning("matrix %s: could not read held events: %s", a.user_id, type(e).__name__)
        if a.undecrypted:
            log.info("matrix %s: %d undecrypted events still held", a.user_id, len(a.undecrypted))

    async def _event(self, a: Account, rid: str, ev) -> None:
        from nio import MegolmEvent
        eid = getattr(ev, "event_id", None)
        if not eid:
            return
        src = dict(getattr(ev, "source", {}) or {})
        if src.get("state_key") is not None or src.get("type") == "m.room.member":
            return                                       # state: read on demand (group_info)
        if isinstance(ev, MegolmEvent):
            ev = await self._decrypt(a, rid, ev)
            if isinstance(ev, MegolmEvent):
                if eid not in self.seen:                 # another of our accounts may hold the key
                    await self._hold(a, rid, ev)
                return
            src = dict(ev.source or {})
        if not self._first(eid):
            return                                       # another of our accounts handled it
        sender = src.get("sender") or getattr(ev, "sender", None)
        if not sender or sender in self.by_user:
            return                                       # our own accounts' posts (sent through us)
        etype = src.get("type")
        content = src.get("content") or {}
        ts = int(src.get("origin_server_ts") or time.time() * 1000)
        key, kind, _ = self._conv(a, rid, sender)
        if self.gw.closed(self.name, key, kind):
            return                                       # unlisted room: nothing fetched or stored
        rel = content.get("m.relates_to") or {}
        if etype == "m.reaction" and rel.get("rel_type") == "m.annotation":
            self._remember(self.reacted, eid, (rid, rel.get("event_id"), rel.get("key", ""), sender))
            self.gw.inbound_reaction(self.name, key, kind, sender, rel.get("event_id"), rel.get("key", ""), False, ts)
            return
        if etype == "m.room.redaction":
            target = src.get("redacts") or content.get("redacts")
            if r := self.reacted.pop(target, None):
                self.gw.inbound_reaction(self.name, key, kind, sender, r[1], r[2], True, ts)
            elif target:
                self.gw.inbound_delete(self.name, key, kind, sender, target, ts)
            return
        sender_d = {"id": sender, "kind": "human", "number": None, "name": self._name(a, rid, sender)}
        if etype in POLL_RESPONSES and rel.get("rel_type") == "m.reference" and rel.get("event_id"):
            # A vote: this gateway's polls give each option its index as its id. On anyone else's
            # poll the ids mean nothing here, so it goes no further, in a direct chat either
            if not self._our_poll(key, kind, rel["event_id"]):
                return
            body = content.get(POLL_RESPONSE) or {}
            picked = body.get("answers") if isinstance(body, dict) else None
            if picked is None:                           # the stable form (Matrix 1.7)
                picked = content.get("m.selections")
            if not isinstance(picked, list):
                return                                   # malformed: no vote at all, not an empty one
            # Only ids as this gateway issues them ("0", "1", ...); core keeps those within the poll's options
            options = [_POLL_IDS[x] for x in picked if isinstance(x, str) and x in _POLL_IDS]
            if picked and not options:
                return                                   # ids this gateway never issued: not a withdrawal
            await self.gw.inbound_message(Inbound(
                channel=self.name, conversation_key=key, kind=kind, sender=sender_d, platform_id=eid,
                time_ms=ts, parts=[{"type": "poll_vote", "poll": rel["event_id"], "options": options,
                                    "vote_count": None}],
                addressed=kind == "direct"))
            return
        if etype != "m.room.message":
            return
        if rel.get("rel_type") == "m.replace":
            new = content.get("m.new_content") or {}
            text, styles, mentions = read(new)
            parts = [self._text_part(text, styles)] if text else []
            addressee = self._addressee(a, kind, mentions, new, rid, None, text)
            log.info("matrix %s edit in %s (%s) from %s: %s of %s %s", a.user_id, self._label(rid, kind), rid,
                     sender, eid, rel.get("event_id"), permalink(rid, rel.get("event_id"), _server(sender)))
            self.gw.inbound_edit(self.name, key, kind, sender, rel.get("event_id"), parts, ts,
                                 mentions=self._marked(mentions), addressed=addressee is not None or kind == "direct",
                                 sender=sender_d)
            return
        parts, text_mentions = await self._parts(a, content)
        if not parts:
            return
        thread = rel.get("event_id") if rel.get("rel_type") == "m.thread" else None
        reply = (rel.get("m.in_reply_to") or {}).get("event_id")
        if thread and rel.get("is_falling_back"):
            reply = thread                               # a plain message in the thread, not a quote
        text = " ".join(p.get("text", "") for p in parts if p.get("type") == "text")
        addressee = self._addressee(a, kind, text_mentions, content, rid, reply, text)
        addressed = kind == "direct" or self.cfg.groups == "all" or addressee is not None
        via = _server(sender)
        link = permalink(rid, eid, via)
        log.info("matrix %s in %s (%s) from %s: %s %s", a.user_id, self._label(rid, kind), rid, sender, eid, link)
        await self.gw.inbound_message(Inbound(
            channel=self.name, conversation_key=key, kind=kind, sender=sender_d, platform_id=eid,
            time_ms=ts, parts=parts, reply_to_platform=reply, thread_platform=thread,
            addressed=addressed, addressee=addressee,
            extra={"event_id": eid, "permalink": link, "mentions": self._marked(text_mentions)}))

    def _label(self, rid: str, kind: str | None = None) -> str:
        return self.gw.listed(self.name, {"room": rid}) or ("direct" if kind == "direct" else "unlisted")

    @staticmethod
    def _remember(d: OrderedDict, k, v) -> None:
        d[k] = v
        if len(d) > SEEN:
            d.popitem(last=False)

    def _marked(self, mentions: list[dict]) -> list[dict]:
        return [{**m, "self": m["id"] in self.by_user} for m in mentions]

    def _named(self, a: Account, rid: str, text: str) -> str | None:
        """One of our accounts named in plain text, as people type it without picking the pill
        (Element makes a pill only from autocomplete): @localpart, the full MXID, or @ and the room
        display name, each as a whole word, any case. Always with @: a bare name ("shmobster is
        broken") is what `groups: names` opts into, as on Signal."""
        for uid, acct in self.by_user.items():
            names = [uid, "@" + _local(uid)]
            if dn := self._name(a, rid, uid):
                names.append(dn)
            for n in names:
                if re.search(r"(?<![\w@])@" + re.escape(n.lstrip("@")) + r"(?![\w-]|:\w)", text, re.IGNORECASE):
                    return uid
        return None

    def _addressee(self, a: Account, kind: str, mentions: list[dict], content: dict, rid: str,
                   reply: str | None, text: str = "") -> str | None:
        """The consumer whose account this message is for: mentioned (pill, m.mentions, or named in
        the text), replied to, or messaged directly. None: none of ours."""
        ids = [m["id"] for m in mentions] + list((content.get("m.mentions") or {}).get("user_ids") or [])
        if text and (named := self._named(a, rid, text)):
            ids.append(named)
        for uid in ids:
            if uid in self.by_user:
                return self.by_user[uid].cfg.consumer
        if reply and reply in self.sent:
            return self.by_user[self.sent[reply]].cfg.consumer
        if kind == "direct":
            return a.cfg.consumer
        return None

    def _name(self, a: Account, rid: str, user_id: str) -> str | None:
        room = a.client.rooms.get(rid)
        u = room.users.get(user_id) if room else None
        return getattr(u, "display_name", None) or None

    @staticmethod
    def _text_part(text: str, styles: list[dict]) -> dict:
        p = {"type": "text", "text": text}
        if styles:
            p["styles"] = styles
        return p

    async def _parts(self, a: Account, content: dict) -> tuple[list[dict], list[dict]]:
        mtype = content.get("msgtype")
        if mtype in TEXT_TYPES:
            text, styles, mentions = read(content)
            if mtype == "m.emote" and text:
                text = "* " + text
                styles = [{**s, "start": s["start"] + 2} for s in styles]
                mentions = [{**m, "start": m["start"] + 2} for m in mentions]
            return ([self._text_part(text, styles)] if text else []), mentions
        if mtype in FILE_TYPES:
            return [await self._file(a, content)], []
        if content.get("body"):
            return [{"type": "text", "text": str(content["body"])}], []
        return [], []

    async def _file(self, a: Account, content: dict) -> dict:
        from nio.crypto.attachments import decrypt_attachment
        info = content.get("info") or {}
        name = content.get("filename") or content.get("body") or "file"
        ctype = info.get("mimetype") or mimetypes.guess_type(name)[0]
        part = {"type": "file", "attachment_id": None, "content_type": ctype, "filename": name,
                "size": info.get("size"), "missing": True}
        enc = content.get("file")
        url = (enc or {}).get("url") or content.get("url")
        declared = info.get("size")
        if url and not (isinstance(declared, int) and 0 <= declared <= MAX_DOWNLOAD):
            log.warning("matrix %s: file %s not downloaded: %s", a.user_id, url,
                        "no declared size" if not isinstance(declared, int) else f"{declared} bytes is over the cap")
        elif url:
            try:
                data = await self._download(a, url, declared)
                if enc:
                    data = decrypt_attachment(data, enc["key"]["k"], enc["hashes"]["sha256"], enc["iv"])
                part = self.gw.store.put_file(data, ctype, name)
            except Exception as e:                       # noqa: BLE001 -- the part says missing
                log.warning("matrix %s: file %s download failed: %s", a.user_id, url, type(e).__name__)
        if content.get("filename") and content.get("body") and content["body"] != content["filename"]:
            part["caption"] = content["body"]           # Matrix 1.10: body is the caption when filename is set
        if content.get("msgtype") == "m.audio" and info.get("duration"):
            part["duration_s"] = round(info["duration"] / 1000, 2)
        if content.get("org.matrix.msc3245.voice") is not None:
            part["voice_note"] = True
        return part

    # ================================================================ outbound
    def direct_key(self, address: str) -> dict:
        return {"user": address.strip()}

    async def set_avatar(self, path: str, data: bytes, content_type: str, sha256: str,
                         consumer: str | None = None) -> str:
        """The calling consumer's own account only, never another's. Uploaded unencrypted: a
        profile picture is public to whoever can see the account. "unchanged" when the gateway
        last set this image and the account's avatar_url is still the one it set."""
        from nio import ProfileGetAvatarResponse, ProfileSetAvatarResponse
        a = self.by_consumer.get(consumer)
        if a is None:
            raise Unsupported(f"consumer {consumer} owns no Matrix account")
        if not a.ready.is_set() or not a.client:
            raise ConnectionError("matrix has not synced yet")
        last = self.gw.store.avatar(self.name, a.user_id)
        if last and last["sha256"] == sha256:
            async with _answer_within(ANSWER_S):
                cur = await a.client.get_avatar(a.user_id)
            if not isinstance(cur, ProfileGetAvatarResponse):
                raise ConnectionError(f"matrix {getattr(cur, 'message', cur)}")
            if cur.avatar_url == last["ref"]:
                return "unchanged"
        async with _answer_within(UPLOAD_S):
            up, _ = await a.client.upload(io.BytesIO(data), content_type=content_type,
                                          filename="avatar" + (mimetypes.guess_extension(content_type) or ""),
                                          encrypt=False, filesize=len(data))
        if not hasattr(up, "content_uri"):
            raise ConnectionError(f"matrix upload failed: {getattr(up, 'message', up)}")
        async with _answer_within(ANSWER_S):
            r = await a.client.set_avatar(up.content_uri)
        if not isinstance(r, ProfileSetAvatarResponse):
            raise ConnectionError(f"matrix {getattr(r, 'message', r)}")
        self.gw.store.set_avatar(self.name, a.user_id, sha256, up.content_uri)
        log.info("matrix %s: avatar set (%s)", a.user_id, sha256[:12])
        return "set"

    def _as(self, consumer: str | None, rid: str | None = None, event_id: str | None = None) -> Account:
        """The account an operation goes out as: the one that sent the event (edits, deletes), else
        the consumer's own, else (admin sends) the first account in the room."""
        if event_id and event_id in self.sent:
            return self.by_user[self.sent[event_id]]
        if consumer in self.by_consumer:
            return self.by_consumer[consumer]
        c = self.gw.cfg.consumers.get(consumer) if consumer else None
        if consumer and (c is None or "admin" not in c.scopes):
            raise PermanentError(f"consumer {consumer} owns no Matrix account")
        for a in self.accounts:                          # admin operations: any account in the room
            if rid is None or (a.client and (not a.client.rooms or rid in a.client.rooms)):
                return a
        raise PermanentError("no Matrix account is in that room")

    async def _room(self, a: Account, key: dict, create: bool = True) -> str | None:
        """The room for a key as account `a` sees it: a listed room, or its direct chat with a person
        (when there is none: created, encrypted, or None without `create`)."""
        await a.ready.wait()                             # rooms are known after the first sync
        if "room" in key:
            if a.client.rooms and key["room"] not in a.client.rooms:
                raise NotMember(f"{a.user_id} is not in that room")
            return key["room"]
        user = key["user"]
        def one_to_one(rid: str) -> bool:                # m.direct can outlive a chat that grew
            room = a.client.rooms.get(rid)
            return (room is not None and not self.gw.listed(self.name, {"room": rid})
                    and set(room.users) <= {a.user_id, user} and user in room.users)
        for rid in a.direct.get(user, []):
            if one_to_one(rid):
                return rid
        for rid in a.client.rooms:
            if one_to_one(rid):
                return rid
        if not create:
            return None
        from nio import RoomCreateResponse, RoomPreset
        r = await a.client.room_create(is_direct=True, invite=[user], preset=RoomPreset.trusted_private_chat,
                                       initial_state=[{"type": "m.room.encryption", "state_key": "",
                                                       "content": {"algorithm": "m.megolm.v1.aes-sha2"}}])
        if not isinstance(r, RoomCreateResponse):
            raise ConnectionError(f"matrix: could not open a direct chat: {getattr(r, 'message', r)}")
        self._new_rooms.add(r.room_id)
        a.direct.setdefault(user, []).append(r.room_id)
        await a.keys.http.put(f"/user/{quote(a.user_id)}/account_data/m.direct", json=a.direct)
        return r.room_id

    async def _encrypted(self, a: Account, rid: str) -> None:
        """Refuse to send into a room that is not end-to-end encrypted. A room created a moment ago
        is known, with its encryption state, after the next sync: wait for it briefly."""
        for _ in range(30):
            room = a.client.rooms.get(rid)
            if room is not None and room.encrypted:
                self._new_rooms.discard(rid)
                return
            if room is not None and rid not in self._new_rooms:
                break                                    # a known room, its state synced: not encrypted
            await asyncio.sleep(0.5)
        raise PermanentError("matrix: the room is not end-to-end encrypted; the gateway sends only into encrypted rooms")

    async def _send(self, a: Account, rid: str, etype: str, content: dict) -> str:
        from nio import RoomSendResponse
        await self._encrypted(a, rid)
        r = await a.client.room_send(rid, etype, content, ignore_unverified_devices=True)
        if not isinstance(r, RoomSendResponse):
            raise _error(r)
        self._remember(self.sent, r.event_id, a.user_id)
        rel = (content.get("m.relates_to") or {}).get("rel_type") or "reply" if content.get("m.relates_to") else "new"
        log.info("matrix %s out %s %s in %s (%s): %s %s", a.user_id, etype, rel, self._label(rid), rid, r.event_id,
                 permalink(rid, r.event_id, _server(a.user_id)))
        return r.event_id

    def _names(self, a: Account, rid: str):
        def name_of(uid: str) -> str:
            return self._name(a, rid, uid) or uid
        return name_of

    def _content(self, a: Account, rid: str, parts: list[dict]) -> dict | None:
        texts = [p for p in parts if p.get("type") == "text"]
        if not texts:
            return None
        text, styles, mentions, at = [], [], [], 0
        for i, p in enumerate(texts):
            if i:
                text.append("\n")
                at += 1
            text.append(p["text"])
            styles += [{**s, "start": s["start"] + at} for s in p.get("styles") or []]
            mentions += [{**m, "start": m["start"] + at} for m in p.get("mentions") or []]
            at += len(p["text"].encode("utf-16-le")) // 2
        return {"msgtype": "m.text", **render("".join(text), styles, mentions, self._names(a, rid))}

    @staticmethod
    def _relate(content: dict, reply_to: dict | None) -> str | None:
        """Into the thread of the message answered, quoting it; outside threads, a quote-reply."""
        if not reply_to:
            return None
        thread = reply_to.get("thread")
        if thread:
            content["m.relates_to"] = {"rel_type": "m.thread", "event_id": thread, "is_falling_back": False,
                                       "m.in_reply_to": {"event_id": reply_to["platform_id"]}}
        else:
            content["m.relates_to"] = {"m.in_reply_to": {"event_id": reply_to["platform_id"]}}
        return thread

    async def send(self, key, parts, reply_to, consumer=None):
        a = self._as(consumer, key.get("room"))
        rid = await self._room(a, key)
        if poll := next((p for p in parts if p.get("type") == "poll"), None):
            eid = await self._send(a, rid, POLL_START, _poll_content(poll))
            # The id goes back to be stored at once: a vote may come before a key backup ends,
            # and it is matched to this poll only once its id is stored
            asyncio.get_running_loop().create_task(self._feed_backup(a))
            return eid, None
        eid, thread = None, None
        content = self._content(a, rid, parts)
        if content:
            thread = self._relate(content, reply_to)
            eid = await self._send(a, rid, "m.room.message", content)
        await self._encrypted(a, rid)                    # never upload a file in the clear
        encrypted = True
        for p in parts:
            if p.get("type") != "file":
                continue
            row = self.gw.store.file(p["attachment_id"])
            data = Path(row["path"]).read_bytes()
            ctype = row["content_type"] or "application/octet-stream"
            name = row["filename"] or "file"
            up, keys = await a.client.upload(io.BytesIO(data), content_type=ctype, filename=name,
                                             encrypt=encrypted, filesize=len(data))
            if not hasattr(up, "content_uri"):
                raise ConnectionError(f"matrix upload failed: {getattr(up, 'message', up)}")
            major = ctype.split("/", 1)[0]
            fc = {"msgtype": {"image": "m.image", "audio": "m.audio", "video": "m.video"}.get(major, "m.file"),
                  "body": p.get("caption") or name, "filename": name,
                  "info": {"mimetype": ctype, "size": len(data)}}
            if encrypted:
                fc["file"] = {**(keys or {}), "url": up.content_uri}
            else:
                fc["url"] = up.content_uri
            t = self._relate(fc, reply_to)
            thread = thread or t
            fid = await self._send(a, rid, "m.room.message", fc)
            eid = eid or fid
        await self._feed_backup(a)
        return eid, thread

    async def act(self, key: dict, op: str, payload: dict) -> None:
        """Voting on a poll and ending one (MSC3381, as Element sends them)."""
        event_id = payload["target"]["platform_id"]
        if op == "poll_end":
            # Only the account that sent a poll can end it, whoever asks. `sent` forgets at a
            # restart; the stored sender still says whose account it was
            poll = self.gw.store.message(payload["message_id"])
            a = self._as(poll["consumer"] if poll else payload.get("consumer"), key.get("room"), event_id)
        else:
            a = self._as(payload.get("consumer"), key.get("room"))
        rid = await self._room(a, key)
        ref = {"rel_type": "m.reference", "event_id": event_id}
        if op == "poll_vote":
            await self._send(a, rid, POLL_RESPONSE, {"m.relates_to": ref, POLL_RESPONSE: {
                "answers": [str(i) for i in payload["options"]]}})
        elif op == "poll_end":
            await self._send(a, rid, POLL_END, {"m.relates_to": ref, POLL_END: {},
                                                 "org.matrix.msc1767.text": "The poll has ended."})
        else:
            raise PermanentError(f"{op} is not supported on Matrix")

    async def edit(self, key, platform_id, parts, consumer=None):
        a = self._as(consumer, key.get("room"), platform_id)
        rid = await self._room(a, key)
        new = self._content(a, rid, parts)
        if not new:
            raise PermanentError("an edit needs text")
        content = {"msgtype": "m.text", "body": "* " + new["body"], "m.new_content": new,
                   "m.relates_to": {"rel_type": "m.replace", "event_id": platform_id}}
        await self._send(a, rid, "m.room.message", content)

    async def delete(self, key, platform_id, consumer=None):
        from nio import RoomRedactResponse
        a = self._as(consumer, key.get("room"), platform_id)
        rid = await self._room(a, key)
        r = await a.client.room_redact(rid, platform_id)
        if not isinstance(r, RoomRedactResponse):
            raise PermanentError(f"matrix {getattr(r, 'message', r)}")
        log.info("matrix %s out redaction of %s in %s (%s): %s", a.user_id, platform_id, self._label(rid), rid,
                 permalink(rid, platform_id, _server(a.user_id)))

    async def react(self, key, target, emoji, remove, consumer=None):
        from nio import RoomRedactResponse
        a = self._as(consumer, key.get("room"))
        rid = await self._room(a, key)
        k = (rid, target["platform_id"], emoji, a.user_id)
        if remove:
            eid = self.reactions.pop(k, None)
            if not eid:
                raise PermanentError("that reaction was not made by this gateway since it started")
            r = await a.client.room_redact(rid, eid)
            if not isinstance(r, RoomRedactResponse):
                raise PermanentError(f"matrix {getattr(r, 'message', r)}")
            return
        eid = await self._send(a, rid, "m.reaction", {"m.relates_to": {
            "rel_type": "m.annotation", "event_id": target["platform_id"], "key": emoji}})
        self._remember(self.reactions, k, eid)

    async def typing(self, key, on, consumer=None):
        from nio import RoomTypingResponse
        a = self._as(consumer, key.get("room"))
        async with _answer_within(ANSWER_S):
            rid = await self._room(a, key, create=False)
            if rid is None:
                return                                   # no chat with that person yet: nobody would see it
            r = await a.client.room_typing(rid, typing_state=on, timeout=30000)
        if not isinstance(r, RoomTypingResponse):
            raise _error(r)

    async def history(self, key, thread_platform_id, limit, consumer=None):
        """Newest last, decrypted. With a thread: its root and the messages in it, from the recent
        room history (the last few hundred events)."""
        from nio import MegolmEvent, RoomMessagesResponse
        a = self._as(consumer, key.get("room"))
        limit = max(1, min(int(limit), 200))
        want = limit if not thread_platform_id else 300
        async with _answer_within(ANSWER_S):
            rid = await self._room(a, key, create=False)
            if rid is None:
                return []
            r = await a.client.room_messages(rid, start=None, limit=want)
        if not isinstance(r, RoomMessagesResponse):
            raise _error(r)
        out = []
        for ev in reversed(r.chunk):
            if isinstance(ev, MegolmEvent):
                ev = await self._decrypt(a, rid, ev)
            src = getattr(ev, "source", {}) or {}
            if src.get("type") != "m.room.message":
                continue
            content = src.get("content") or {}
            rel = content.get("m.relates_to") or {}
            if rel.get("rel_type") == "m.replace":
                continue
            thread = rel.get("event_id") if rel.get("rel_type") == "m.thread" else None
            if thread_platform_id and thread_platform_id not in (thread, src.get("event_id")):
                continue
            sender = src.get("sender")
            kind = "self" if sender in self.by_user else "human"
            mtype = content.get("msgtype")
            mentions = []
            if mtype in FILE_TYPES:
                parts = [{"type": "file", "attachment_id": None, "content_type": (content.get("info") or {}).get("mimetype"),
                          "filename": content.get("filename") or content.get("body"),
                          "size": (content.get("info") or {}).get("size"), "missing": True}]
            else:
                text, styles, mentions = read(content)
                parts = [self._text_part(text, styles)] if text else []
            out.append({"platform_id": src.get("event_id"), "thread": thread,
                        "time": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime((src.get("origin_server_ts") or 0) / 1000)),
                        "sender": {"id": sender, "kind": kind, "name": self._name(a, rid, sender)},
                        "parts": parts, "mentions": self._marked(mentions)})
        return out[-limit:]

    # ================================================================ openness
    async def group_info(self, key: dict) -> dict:
        """Members and openness from the room's state. Open when anyone but an invited person can
        get in or read it, or when members other than admins can invite: join rule other than
        invite, invite level below the admin level, world-readable history, guest access on a
        room that is joinable anyway, or no end-to-end encryption (the gateway would not send there).
        Admin: power level at or above what it takes to change the join rules or the power levels.
        Room version 12 creators (m.room.create sender and additional_creators) outrank everyone."""
        from nio import RoomGetStateResponse
        rid = key.get("room")
        if not all(x.ready.is_set() for x in self.accounts):
            raise ConnectionError("matrix has not synced yet")      # unknown, not "not a member"
        a = next((x for x in self.accounts if x.client and rid in x.client.rooms), None)
        if a is None:
            raise NotMember("no Matrix account of this gateway is in that room")
        async with _answer_within(ANSWER_S):
            r = await a.client.room_get_state(rid)
        if not isinstance(r, RoomGetStateResponse):
            raise ConnectionError(f"matrix {getattr(r, 'message', r)}")
        state = {(e.get("type"), e.get("state_key")): e for e in r.events}

        def content(t: str) -> dict:
            return (state.get((t, "")) or {}).get("content") or {}

        create = state.get(("m.room.create", "")) or {}
        creators = set()
        version = str(content("m.room.create").get("room_version", "1"))
        if version.isdigit() and int(version) >= 12:           # MSC4289: creators outrank power levels
            creators = {create.get("sender"), *(content("m.room.create").get("additional_creators") or [])}
        pl = content("m.room.power_levels")
        users = pl.get("users") or {}
        events = pl.get("events") or {}
        state_default = pl.get("state_default", 50)
        admin_level = min(events.get("m.room.join_rules", state_default), events.get("m.room.power_levels", state_default))

        def level(uid: str) -> float:
            return float("inf") if uid in creators else users.get(uid, pl.get("users_default", 0))

        members = []
        for (t, sk), e in state.items():
            if t == "m.room.member" and (e.get("content") or {}).get("membership") == "join":
                members.append({"id": sk, "number": None, "admin": level(sk) >= admin_level,
                                "self": sk in self.by_user})
        reasons = []
        rule = content("m.room.join_rules").get("join_rule", "invite")
        if rule != "invite":
            reasons.append(f"the join rule is {rule}: people can join without an invite")
        if pl.get("invite", 0) < admin_level:
            reasons.append("members other than admins can invite")
        if content("m.room.history_visibility").get("history_visibility") == "world_readable":
            reasons.append("history is world-readable")
        # Under the invite rule a guest needs an invite like anyone else, and Element sets can_join
        # on private rooms by default: guest access only widens a room that is already joinable.
        if rule != "invite" and content("m.room.guest_access").get("guest_access") == "can_join":
            reasons.append("guests can join")
        # The gateway sends only into encrypted rooms: an agent's reply here would be refused.
        if content("m.room.encryption").get("algorithm") is None:
            reasons.append("the room is not end-to-end encrypted")
        return {"members": members, "open": reasons}
