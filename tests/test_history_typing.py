"""History and typing answer adapter refusals as Error JSON, never a plain-text 500."""
from voitta_gateway.adapters.base import NotMember, PermanentError

from .test_slack import config, started, web


def error_body(r, status, code):
    assert r.status_code == status, r.text
    assert r.headers["content-type"].startswith("application/json")
    body = r.json()
    assert set(body) == {"error"} and set(body["error"]) == {"code", "message"}
    assert body["error"]["code"] == code and body["error"]["message"]
    return body


async def conversation(gateway, web):
    gw, sl = await started(gateway, web, config())
    r = await gw.client.post("/v1/messages", json={"to": {"conversation": "c1"},
                                                   "parts": [{"type": "text", "text": "hi"}]})
    assert r.status_code == 202, r.text
    return gw, sl, r.json()["conversation_id"]


async def test_history_and_typing_map_adapter_errors(gateway, web):
    gw, sl, cid = await conversation(gateway, web)

    r = await gw.client.get(f"/v1/conversations/{cid}/history", params={"before": "msg_x"})
    error_body(r, 422, "unsupported")
    r = await gw.client.post(f"/v1/conversations/{cid}/typing", json={"on": True})
    error_body(r, 422, "unsupported")

    web.fail["conversations_history"] = "not_in_channel"
    error_body(await gw.client.get(f"/v1/conversations/{cid}/history"), 403, "forbidden")
    web.fail["conversations_history"] = "ratelimited"
    error_body(await gw.client.get(f"/v1/conversations/{cid}/history"), 503, "unavailable")
    web.fail.clear()

    async def history_not_member(*_a, **_k):
        raise NotMember("not in that room")

    async def history_permanent(*_a, **_k):
        raise PermanentError("owns no account")

    async def history_unavailable(*_a, **_k):
        raise ConnectionError("homeserver read failed")

    async def history_leftover(*_a, **_k):
        raise RuntimeError("adapter blew up")

    sl.history = history_not_member
    error_body(await gw.client.get(f"/v1/conversations/{cid}/history"), 409, "not_member")
    sl.history = history_permanent
    error_body(await gw.client.get(f"/v1/conversations/{cid}/history"), 403, "forbidden")
    sl.history = history_unavailable
    error_body(await gw.client.get(f"/v1/conversations/{cid}/history"), 503, "unavailable")
    sl.history = history_leftover
    error_body(await gw.client.get(f"/v1/conversations/{cid}/history"), 503, "unavailable")

    sl.capabilities = {**sl.capabilities, "typing": True}

    async def typing_not_member(*_a, **_k):
        raise NotMember("not in that room")

    async def typing_permanent(*_a, **_k):
        raise PermanentError("owns no account")

    async def typing_unavailable(*_a, **_k):
        raise ConnectionError("homeserver write failed")

    async def typing_leftover(*_a, **_k):
        raise RuntimeError("adapter blew up")

    sl.typing = typing_not_member
    error_body(await gw.client.post(f"/v1/conversations/{cid}/typing", json={"on": True}), 409, "not_member")
    sl.typing = typing_permanent
    error_body(await gw.client.post(f"/v1/conversations/{cid}/typing", json={"on": True}), 403, "forbidden")
    sl.typing = typing_unavailable
    error_body(await gw.client.post(f"/v1/conversations/{cid}/typing", json={"on": True}), 503, "unavailable")
    sl.typing = typing_leftover
    error_body(await gw.client.post(f"/v1/conversations/{cid}/typing", json={"on": True}), 503, "unavailable")
