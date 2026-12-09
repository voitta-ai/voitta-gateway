"""Unaddressed group text held in memory and handed to the next addressed turn (#29).

Since #25 a group message that addresses no one keeps only that someone spoke.
So an agent asked to "see above" cannot see above. In a closed group every
member can scroll up and read those words, so an agent serving that group loses
nothing by being shown them. A conversation can opt in with
`unaddressed_context`, and this buffer then keeps that text.

Nothing here is written down. The words never go into the database, the event
log or a log line. A restart forgets them, and that is the point: what is
written down outlives the group's closedness and the operator's opt-in.
Released rows reach a consumer as an overlay on the event at delivery time
(`Gateway.with_context`), never inside the stored event.
"""
from __future__ import annotations

import time
from dataclasses import dataclass, field


@dataclass
class _Snapshot:
    label: str
    consumer: str
    max_age_s: float
    rows: list[dict]
    asker: list[str]


@dataclass
class _Group:
    rows: list[dict] = field(default_factory=list)
    # A consumer's watermark: the highest row seq already handed to it. A row is
    # released to a consumer at most once.
    released: dict[str, int] = field(default_factory=dict)
    # Members as of the last read, by account id and by number, and when the
    # gateway first saw each member that was not in the read before it. A member
    # present at the first read has no known join, so nothing is withheld from it.
    members: set[str] | None = None
    joined: dict[str, float] = field(default_factory=dict)


class UnaddressedBuffer:
    def __init__(self):
        self._groups: dict[str, _Group] = {}
        self._snapshots: dict[str, _Snapshot] = {}         # event id -> what that event released
        self._seq = 0

    def _group(self, label: str) -> _Group:
        return self._groups.setdefault(label, _Group())

    # ------------------------------------------------------------ membership
    def saw_members(self, label: str, members: list[dict], max_messages: int, max_age_s: float) -> None:
        """A fresh read of the group's members. A member missing from the previous read joined
        now, as far as the gateway can know: Signal does not say when someone joined, and a new
        member cannot scroll back to what was said before they came in."""
        g = self._group(label)
        ids = {a for m in members for a in (m.get("id"), m.get("number")) if a}
        now = time.time()
        if g.members is not None:
            for m in members:
                keys = [a for a in (m.get("id"), m.get("number")) if a]
                if keys and not any(k in g.members for k in keys):
                    for k in keys:
                        g.joined[k] = now
        g.joined = {k: t for k, t in g.joined.items() if k in ids}   # left: a rejoin is a new join
        g.members = ids
        # An asker seen gone loses the turn's snapshot now: a later rejoin is a new join, and
        # must not bring back what that turn carried
        for eid in [e for e, s in self._snapshots.items()
                    if s.label == label and not any(k in ids for k in s.asker)]:
            del self._snapshots[eid]
        # Also the clock for a quiet group: without this, nothing would prune it, and its text
        # would sit in memory past max_age_s until someone spoke or asked
        self._prune(label, max_messages, max_age_s)

    # ------------------------------------------------------------ buffering
    def add(self, label: str, row: dict, max_messages: int, max_age_s: float) -> None:
        self._seq += 1
        self._group(label).rows.append({**row, "_seq": self._seq, "_at": time.time()})
        self._prune(label, max_messages, max_age_s)

    def _prune(self, label: str, max_messages: int, max_age_s: float) -> None:
        g = self._groups.get(label)
        if g is None:
            return
        cutoff = time.time() - max_age_s
        g.rows = [r for r in g.rows if r["_at"] >= cutoff][-max_messages:]
        self._expire()

    def _expire(self) -> None:
        """Snapshots keep each row only as long as the buffer would, by the row's own arrival:
        a redelivery within that bound still carries it, and nothing outlives max_age_s because
        an idle group never prunes. Run on every add, take and delivery."""
        now = time.time()
        for eid, snap in list(self._snapshots.items()):
            snap.rows = [r for r in snap.rows if r["_at"] >= now - snap.max_age_s and not r.get("_gone")]
            if not snap.rows:
                del self._snapshots[eid]

    def _held(self, label: str, message_id: str) -> list[dict]:
        """Every copy of a message held for a group: in the buffer, and in snapshots, which keep
        rows the buffer has already evicted by count."""
        refs = [r for r in self._group(label).rows if r["message_id"] == message_id]
        refs += [r for s in self._snapshots.values() if s.label == label
                 for r in s.rows if r["message_id"] == message_id]
        return refs

    def edit(self, label: str, message_id: str, parts: list[dict], mentions: list[dict] | None) -> None:
        """A buffered message was edited: the buffer, and any snapshot holding it (even one whose
        row the buffer has evicted), now reads the new text."""
        if not parts:                                         # an edit down to no text: nothing left to show
            self.drop(label, message_id)
            return
        for r in self._held(label, message_id):
            r["parts"] = parts
            r["mentions"] = mentions

    def drop(self, label: str, message_id: str) -> None:
        """A buffered message was deleted, or now addressed someone and went out on its own. It
        leaves the buffer and every snapshot not yet fetched."""
        for r in self._held(label, message_id):
            r["_gone"] = True
        g = self._group(label)
        g.rows = [r for r in g.rows if r["message_id"] != message_id]

    def drop_group(self, label: str) -> None:
        """The group is open, or its state is unknown: forget its words, including what an
        event released but no consumer has fetched yet."""
        g = self._groups.get(label)
        if g is not None:
            for r in g.rows:
                r["_gone"] = True
            g.rows = []
        for eid in [e for e, s in self._snapshots.items() if s.label == label]:
            del self._snapshots[eid]

    # ------------------------------------------------------------ release
    def take(self, label: str, consumer: str, asker: list[str], last_post: float | None,
             max_messages: int, max_age_s: float) -> list[dict]:
        """The rows to hand `consumer` with an event addressed to it by `asker` (the sender's
        account id and number): newer than the consumer's last post here and than what it was
        handed before, and not from before the asker joined. Advances the watermark past every
        row now buffered, released or not, so none of them is offered to this consumer again."""
        self._prune(label, max_messages, max_age_s)
        g = self._groups.get(label)
        if g is None or not g.rows or g.members is None:
            return []
        keys = [a for a in asker if a]
        if not any(k in g.members for k in keys):
            # Not a member as of the last read: nothing for them, and the watermark stays, so a
            # member asking next still gets what this asker could not be shown
            return []
        joined = max((g.joined[k] for k in keys if k in g.joined), default=None)
        mark = g.released.get(consumer, 0)
        out = [r for r in g.rows if r["_seq"] > mark
               and (last_post is None or r["_at"] > last_post)
               and (joined is None or r["_at"] >= joined)]
        g.released[consumer] = max(g.released.get(consumer, 0), g.rows[-1]["_seq"])
        return out

    def attach(self, event_id: str, label: str, consumer: str, rows: list[dict], max_age_s: float,
               asker: list[str]) -> None:
        if rows:
            self._snapshots[event_id] = _Snapshot(label, consumer, max_age_s, rows, [a for a in asker if a])

    def label_of(self, event_id: str) -> str | None:
        s = self._snapshots.get(event_id)
        return s.label if s else None

    def released(self, event_id: str, consumer: str | None) -> list[dict] | None:
        """What an event released, for its addressee only, as history rows. None: nothing."""
        if event_id not in self._snapshots:
            return None
        self._expire()
        s = self._snapshots.get(event_id)
        if s is None or consumer != s.consumer:
            return None
        g = self._groups.get(s.label)
        if g is None or g.members is None or not any(k in g.members for k in s.asker):
            # The asker has left since (as of the latest member read): the turn they started no
            # longer carries what was said in a group they are no longer in
            del self._snapshots[event_id]
            return None
        return [{k: v for k, v in r.items() if not k.startswith("_")} for r in s.rows]
