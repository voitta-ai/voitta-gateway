"""Unaddressed group text held in memory for the next addressed turn (#29), against the fake signal-cli."""
import asyncio
import os

import pytest

from voitta_gateway.core import Gateway

from .fakes import FakeSignalCli
from .spec_check import streams
from .test_signal import ACCOUNT, PERSON, envelope, up

TWO = "dddddddd-0000-0000-0000-000000000004"
LATE = "eeeeeeee-0000-0000-0000-000000000005"
ADA = {"Authorization": "Bearer ada-token"}
GROUP = {"groupId": "GROUP1", "type": "DELIVER"}


@pytest.fixture
async def fake(monkeypatch):
    # Openness is re-read every 30 s in production; the tests change it and need it seen soon
    monkeypatch.setattr(Gateway, "_OPENNESS_EVERY", 0.1)
    f = FakeSignalCli()
    await f.start()
    yield f
    await f.stop()


def closed_group(fake, members=(PERSON, TWO), link=None, add="ONLY_ADMINS"):
    fake.groups = [{"id": "GROUP1", "name": "Acme Enterprises ops", "isMember": True,
                    "groupInviteLink": link, "permissionAddMember": add,
                    "admins": [{"uuid": PERSON}],
                    "members": [{"uuid": m} for m in (*members, fake.aci)]}]


def config(fake, context: bool | dict | None = True):
    os.environ["ADA_TOKEN"] = "ada-token"
    conv = {"channel": "signal", "key": "GROUP1", "consumers": ["ada"]}
    if context is not None:
        conv["unaddressed_context"] = {} if context is True else context
    return {
        "adapters": {"signal": {"account": ACCOUNT, "spawn": False, "tcp": f"127.0.0.1:{fake.port}"}},
        "consumers": {"agent": {"token_secret": "TEST_TOKEN", "scopes": ["admin"], "events": ["*"]},
                      "ada": {"token_secret": "ADA_TOKEN", "scopes": ["events:read", "messages:send"],
                              "events": ["*"], "names": ["ada"]}},
        "persons": {"p_person": {"signal": [PERSON]}, "p_two": {"signal": [TWO]}, "p_late": {"signal": [LATE]}},
        "policy": {"inbound_allowlist": ["p_person", "p_two", "p_late"]},
        "conversations": {"group1": conv},
    }


async def seen(gw, closed=True):
    for _ in range(100):
        if gw.gw._seen_closed("group1") == closed:
            return
        await asyncio.sleep(0.05)
    raise AssertionError(f"group never seen {'closed' if closed else 'open'}")


async def chatter(fake, ts, text, who=PERSON):
    await fake.receive(envelope(who, ts, dataMessage={"timestamp": ts, "message": text, "groupInfo": GROUP}))


async def ask(gw, fake, ts, who=PERSON, headers=ADA):
    """An @mention of the account; the event as the given consumer receives it."""
    await fake.receive(envelope(who, ts, dataMessage={
        "timestamp": ts, "message": "￼ see above", "groupInfo": GROUP,
        "mentions": [{"uuid": fake.aci, "start": 0, "length": 1}]}))
    return await fetch(gw, ts, headers)


async def fetch(gw, ts, headers=ADA):
    """The message.received with this timestamp, read (again) from the start of the log."""
    for _ in range(100):
        r = await gw.client.get("/v1/events/poll", params={"after": "evt_0", "limit": 1000}, headers=headers)
        for e in r.json()["events"]:
            if e["type"] == "ai.voitta.message.received.v1" and e["data"].get("timestamp") == ts:
                assert not streams().check_event(e), streams().check_event(e)   # the overlay matches the spec
                return e
        await asyncio.sleep(0.05)
    raise AssertionError(f"no message.received for {ts}")


def texts(event):
    return [r["parts"][0]["text"] for r in event["data"].get("unaddressed_context") or []]


def on_disk(gw, needle):
    """Every table, every column: the buffered words must be in none of them."""
    store = gw.gw.store
    for t in store.q("SELECT name FROM sqlite_master WHERE type='table'"):
        for row in store.q(f"SELECT * FROM {t['name']}"):
            if any(needle in str(v) for v in tuple(row)):
                return t["name"]
    return None


async def test_released_to_the_addressed_turn(gateway, fake):
    closed_group(fake)
    gw = await gateway(config(fake))
    await up(gw, fake)
    await seen(gw)
    await chatter(fake, 1001, "the build broke at noon")
    await chatter(fake, 1002, "it was the migration", who=TWO)
    await chatter(fake, 1003, "rolled back now")
    ev = await ask(gw, fake, 1004)
    rows = ev["data"]["unaddressed_context"]
    assert texts(ev) == ["the build broke at noon", "it was the migration", "rolled back now"]
    assert [r["sender"]["id"] for r in rows] == [PERSON, TWO, PERSON]
    assert [r["person_id"] for r in rows] == ["p_person", "p_two", "p_person"]
    assert rows[0]["time"].startswith("1970-01-01T00:00:01.001")
    assert all(r["message_id"].startswith("msg_") for r in rows)

    # Memory only: not in the stored event, not anywhere in the database
    assert on_disk(gw, "the build broke") is None and on_disk(gw, "migration") is None
    stored = await gw.events("message.received")
    assert all("unaddressed_context" not in e["data"] for e in stored)

    # Only the addressee: an admin token sees the event, without the rows
    admin = await ask(gw, fake, 1005, headers={})
    assert "unaddressed_context" not in admin["data"]

    # Released once: asked again with nothing new, nothing comes
    assert texts(await ask(gw, fake, 1006)) == []

    # Only what came after the consumer's own last post in the group
    await chatter(fake, 1007, "before the reply")
    r = await gw.client.post("/v1/messages", headers=ADA, json={
        "to": {"conversation": "group1"}, "parts": [{"type": "text", "text": "on it"}]})
    assert r.status_code == 202
    await gw.wait_event("message.status", pred=lambda e: e["data"]["message_id"] == r.json()["message_id"]
                        and e["data"]["status"] == "sent")             # the group has seen it
    await chatter(fake, 1008, "after the reply")
    assert texts(await ask(gw, fake, 1009)) == ["after the reply"]


async def test_not_opted_in_or_open_carries_none(gateway, fake):
    closed_group(fake)
    gw = await gateway(config(fake, context=None))
    await up(gw, fake)
    await chatter(fake, 2001, "chatter one")
    await chatter(fake, 2002, "chatter two")
    await chatter(fake, 2003, "chatter three")
    ev = await ask(gw, fake, 2004)
    assert "unaddressed_context" not in ev["data"]
    assert gw.gw.unaddressed._groups == {}                    # nothing was even held


async def test_open_group_holds_nothing_and_closing_releases_nothing_from_before(gateway, fake):
    closed_group(fake, link="https://signal.group/#acme")
    gw = await gateway(config(fake))
    await up(gw, fake)
    for _ in range(100):                                     # the first read happened, and said open
        if getattr(gw.gw, "_openness", {}).get("group1"):
            break
        await asyncio.sleep(0.05)
    await chatter(fake, 3001, "said while open")
    assert "unaddressed_context" not in (await ask(gw, fake, 3002))["data"]

    closed_group(fake)                                       # link off on a phone
    await seen(gw)
    await chatter(fake, 3003, "said once closed")
    assert texts(await ask(gw, fake, 3004)) == ["said once closed"]

    # Closed, then opened: what it held is dropped, not released when it closes again
    await chatter(fake, 3005, "held while closed")
    closed_group(fake, add="EVERY_MEMBER")
    await seen(gw, closed=False)
    closed_group(fake)
    await seen(gw)
    assert "unaddressed_context" not in (await ask(gw, fake, 3006))["data"]


async def test_count_and_age_bounds(gateway, fake):
    closed_group(fake)
    gw = await gateway(config(fake, context={"max_messages": 2, "max_age_s": 1.0}))
    await up(gw, fake)
    await seen(gw)
    for i, t in enumerate(("one", "two", "three")):
        await chatter(fake, 4001 + i, t)
    assert texts(await ask(gw, fake, 4004)) == ["two", "three"]    # the newest max_messages

    await chatter(fake, 4005, "too old by the time anyone asks")
    await asyncio.sleep(1.2)
    await chatter(fake, 4006, "recent")
    assert texts(await ask(gw, fake, 4007)) == ["recent"]          # older than max_age_s: gone


async def test_deleted_and_edited_rows(gateway, fake):
    closed_group(fake)
    gw = await gateway(config(fake))
    await up(gw, fake)
    await seen(gw)
    await chatter(fake, 5001, "keep this")
    await chatter(fake, 5002, "regret this")
    await chatter(fake, 5003, "tpyo")
    await fake.receive(envelope(PERSON, 5004, dataMessage={"timestamp": 5004, "groupInfo": GROUP,
                                                         "remoteDelete": {"timestamp": 5002}}))
    await fake.receive(envelope(PERSON, 5005, editMessage={"targetSentTimestamp": 5003, "dataMessage": {
        "timestamp": 5005, "message": "typo fixed", "groupInfo": GROUP}}))
    assert texts(await ask(gw, fake, 5006)) == ["keep this", "typo fixed"]


async def test_restart_carries_none(gateway, fake):
    closed_group(fake)
    cfg = config(fake)
    gw = await gateway(cfg)
    await up(gw, fake)
    await seen(gw)
    for i in range(3):
        await chatter(fake, 6001 + i, f"before the restart {i}")
    for _ in range(100):
        if gw.gw.unaddressed._groups.get("group1") and len(gw.gw.unaddressed._groups["group1"].rows) == 3:
            break
        await asyncio.sleep(0.05)
    else:
        raise AssertionError("the three messages were never held")
    for a in gw.gw.messaging.values():                       # the first gateway goes away
        await a.stop()
    fake.connected.clear()
    gw2 = await gateway(cfg)                                 # same data directory: only memory is lost
    await up(gw2, fake)
    await seen(gw2)
    assert "unaddressed_context" not in (await ask(gw2, fake, 6004))["data"]


async def test_nothing_from_before_the_asker_joined(gateway, fake):
    closed_group(fake)
    gw = await gateway(config(fake))
    await up(gw, fake)
    await seen(gw)
    await chatter(fake, 7001, "before they joined")
    first = gw.gw._openness["group1"][0]
    closed_group(fake, members=(PERSON, TWO, LATE))          # an admin adds someone
    for _ in range(100):
        if gw.gw._openness["group1"][0] > first and gw.gw.unaddressed._groups["group1"].joined:
            break
        await asyncio.sleep(0.05)
    await chatter(fake, 7002, "after they joined")
    assert texts(await ask(gw, fake, 7003, who=LATE)) == ["after they joined"]


async def test_replay_after_eviction_delete_and_expiry(gateway, fake):
    """A redelivered event carries only what is still current: a row deleted after the buffer
    evicted it, or older than max_age_s in a group gone quiet, is not served again."""
    closed_group(fake)
    gw = await gateway(config(fake, context={"max_messages": 1, "max_age_s": 1.0}))
    await up(gw, fake)
    await seen(gw)
    await chatter(fake, 8001, "deleted after eviction")
    assert texts(await ask(gw, fake, 8002)) == ["deleted after eviction"]
    await chatter(fake, 8003, "evicts the first")             # max_messages 1: the first leaves the buffer
    await fake.receive(envelope(PERSON, 8004, dataMessage={"timestamp": 8004, "groupInfo": GROUP,
                                                         "remoteDelete": {"timestamp": 8001}}))
    await asyncio.sleep(0.2)
    assert texts(await fetch(gw, 8002)) == []

    assert texts(await ask(gw, fake, 8005)) == ["evicts the first"]
    await asyncio.sleep(1.2)                                  # nothing new arrives: no prune runs
    assert texts(await fetch(gw, 8005)) == []


async def test_unsent_post_does_not_move_the_cutoff(gateway, fake):
    """A reply that never reached the group (queued, or failed for good) is not a post there."""
    closed_group(fake)
    gw = await gateway(config(fake))
    await up(gw, fake)
    await seen(gw)
    await chatter(fake, 9001, "said before the failed reply")
    cid = gw.gw.store.conversation("signal", {"group": "GROUP1"}, "group")
    gw.gw.store.add_message(cid, "out", None, "failed", consumer="ada")    # no platform id: never sent
    assert texts(await ask(gw, fake, 9002)) == ["said before the failed reply"]


async def test_redelivery_rechecks_closedness(gateway, fake, monkeypatch):
    closed_group(fake)
    gw = await gateway(config(fake))
    await up(gw, fake)
    await seen(gw)
    await chatter(fake, 10001, "shown while closed")
    assert texts(await ask(gw, fake, 10002)) == ["shown while closed"]
    monkeypatch.setattr(Gateway, "_OPENNESS_TTL", 0.0)       # every read is now stale: unknown
    assert texts(await fetch(gw, 10002)) == []


async def test_asker_missing_from_the_roster_leaves_the_rows(gateway, fake):
    """An allowlisted sender the last member read did not list gets nothing, and does not use
    up what a member asking next is owed."""
    closed_group(fake)                                       # LATE is allowlisted, not in the roster
    gw = await gateway(config(fake))
    await up(gw, fake)
    await seen(gw)
    await chatter(fake, 11001, "owed to the next member")
    assert texts(await ask(gw, fake, 11002, who=LATE)) == []
    assert texts(await ask(gw, fake, 11003)) == ["owed to the next member"]


async def test_quiet_group_forgets_on_its_own(gateway, fake):
    """No message, no ask, no fetch: the member re-read alone prunes text past max_age_s."""
    closed_group(fake)
    gw = await gateway(config(fake, context={"max_age_s": 0.5}))
    await up(gw, fake)
    await seen(gw)
    await chatter(fake, 12001, "nobody asks about this")
    await asyncio.sleep(0.2)
    assert gw.gw.unaddressed._groups["group1"].rows
    await asyncio.sleep(1.0)
    assert gw.gw.unaddressed._groups["group1"].rows == []


async def test_asker_who_left_gets_nothing_on_redelivery(gateway, fake):
    closed_group(fake)
    gw = await gateway(config(fake))
    await up(gw, fake)
    await seen(gw)
    await chatter(fake, 13001, "said while they were here", who=PERSON)
    assert texts(await ask(gw, fake, 13002, who=TWO)) == ["said while they were here"]
    closed_group(fake, members=(PERSON,))                    # TWO leaves; the group stays closed
    for _ in range(100):
        if TWO not in gw.gw.unaddressed._groups["group1"].members:
            break
        await asyncio.sleep(0.05)
    assert texts(await fetch(gw, 13002)) == []


async def test_asker_who_left_and_rejoined_gets_nothing_on_redelivery(gateway, fake):
    closed_group(fake)
    gw = await gateway(config(fake))
    await up(gw, fake)
    await seen(gw)
    await chatter(fake, 14001, "said before they left", who=PERSON)
    assert texts(await ask(gw, fake, 14002, who=TWO)) == ["said before they left"]
    closed_group(fake, members=(PERSON,))                    # TWO leaves, the event unfetched
    for _ in range(100):
        if TWO not in gw.gw.unaddressed._groups["group1"].members:
            break
        await asyncio.sleep(0.05)
    closed_group(fake)                                       # and comes back
    for _ in range(100):
        if TWO in gw.gw.unaddressed._groups["group1"].members:
            break
        await asyncio.sleep(0.05)
    assert texts(await fetch(gw, 14002)) == []
