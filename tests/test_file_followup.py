"""A picture sent as its own message right after the sender's addressed text (shmobster#473)."""

from .test_signal import PERSON, envelope, up
from .test_unaddressed_context import ADA, GROUP, TWO, closed_group, config, fake, fetch  # noqa: F401


def follow_config(fake, tmp_path, window=5):
    cfg = config(fake, context=None)
    cfg["adapters"]["signal"].update(attachments_dir=str(tmp_path), file_followup_s=window)
    return cfg


async def text(fake, ts, who=PERSON):
    await fake.receive(envelope(who, ts, dataMessage={
        "timestamp": ts, "message": "￼ here is the chart", "groupInfo": GROUP,
        "mentions": [{"uuid": fake.aci, "start": 0, "length": 1}]}))


async def picture(fake, tmp_path, ts, who=PERSON):
    (tmp_path / f"att{ts}").write_bytes(b"\xff\xd8\xff\xe0 jpeg")
    await fake.receive(envelope(who, ts, dataMessage={
        "timestamp": ts, "groupInfo": GROUP,
        "attachments": [{"id": f"att{ts}", "contentType": "image/jpeg", "size": 9}]}))


async def received(gw, ts):
    r = await gw.client.get("/v1/events/poll", params={"after": "evt_0", "limit": 1000}, headers=ADA)
    return [e for e in r.json()["events"]
            if e["type"] == "ai.voitta.message.received.v1" and e["data"].get("timestamp") == ts]


async def test_picture_right_after_the_text_continues_it(gateway, fake, tmp_path):
    closed_group(fake)
    gw = await gateway(follow_config(fake, tmp_path))
    await up(gw, fake)
    await text(fake, 10_000)
    first = await fetch(gw, 10_000)
    await picture(fake, tmp_path, 11_500)
    ev = await fetch(gw, 11_500)
    d = ev["data"]
    assert d["continues"] == first["data"]["message_id"]
    assert d["addressed"] is True and d["addressed_to"] == "ada"
    [p] = d["parts"]
    assert p["type"] == "file" and p["content_type"] == "image/jpeg" and p["attachment_id"]


async def test_late_or_other_sender_stays_unaddressed(gateway, fake, tmp_path):
    closed_group(fake)
    gw = await gateway(follow_config(fake, tmp_path))
    await up(gw, fake)
    await text(fake, 20_000)
    await fetch(gw, 20_000)
    await picture(fake, tmp_path, 26_000)                    # past the 5 s window
    await picture(fake, tmp_path, 20_500, who=TWO)           # another sender
    await text(fake, 27_000)                                 # a marker: everything before it is processed
    await fetch(gw, 27_000)
    assert await received(gw, 26_000) == [] and await received(gw, 20_500) == []


async def test_off_by_default(gateway, fake, tmp_path):
    closed_group(fake)
    gw = await gateway(follow_config(fake, tmp_path, window=0))
    await up(gw, fake)
    await text(fake, 30_000)
    await fetch(gw, 30_000)
    await picture(fake, tmp_path, 30_500)
    await text(fake, 31_000)
    await fetch(gw, 31_000)
    assert await received(gw, 30_500) == []


async def test_follows_a_message_for_every_consumer(gateway, fake, tmp_path):
    closed_group(fake)
    cfg = follow_config(fake, tmp_path)
    del cfg["conversations"]["group1"]["consumers"]          # served by every consumer: addressed_to null
    gw = await gateway(cfg)
    await up(gw, fake)
    await text(fake, 40_000)
    first = await fetch(gw, 40_000)
    assert first["data"]["addressed_to"] is None
    await picture(fake, tmp_path, 41_000)
    ev = await fetch(gw, 41_000)
    assert ev["data"]["continues"] == first["data"]["message_id"] and ev["data"]["addressed_to"] is None
