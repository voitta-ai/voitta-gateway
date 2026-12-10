"""Matrix account keys the gateway's device needs and the Matrix library lacks.

The bot account is made by a person in Element, which sets up cross-signing,
secret storage (SSSS) and a server-side key backup, and shows a recovery key.
With that key the gateway's device:

- signs itself with the account's self-signing key, so Element and other
  clients see it as verified and keep sharing room keys with it (MSC4153);
- restores the room keys in the backup, so history sent before this device
  existed decrypts;
- backs its own room keys up, so a reinstall (a new device) reads them too.

It never creates cross-signing keys or a backup: that would reset the trust
the person set up. Spec: Client-Server API, "Secret Storage", "Cross-signing",
"Server-side key backups" (m.megolm_backup.v1.curve25519-aes-sha2).
"""
from __future__ import annotations

import base64
import hashlib
import hmac
import json
import logging
from urllib.parse import quote

import httpx
from Crypto.Cipher import AES
from nacl.signing import SigningKey

log = logging.getLogger(__name__)

_B58 = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
BACKUP_ALGORITHM = "m.megolm_backup.v1.curve25519-aes-sha2"
MEGOLM = "m.megolm.v1.aes-sha2"


class KeysError(Exception):
    pass


def b64(data: bytes) -> str:
    return base64.b64encode(data).decode().rstrip("=")


def unb64(s: str) -> bytes:
    return base64.b64decode(s + "=" * (-len(s) % 4))


def canonical(obj) -> bytes:
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()


def decode_recovery_key(text: str) -> bytes:
    """The 32-byte secret-storage key behind a recovery key ("EsTc ...")."""
    n = 0
    s = "".join(text.split())
    for ch in s:
        if ch not in _B58:
            raise KeysError("the recovery key has a character that is not base58")
        n = n * 58 + _B58.index(ch)
    raw = n.to_bytes((n.bit_length() + 7) // 8, "big")
    raw = b"\x00" * (len(s) - len(s.lstrip("1"))) + raw
    parity = 0
    for b in raw:
        parity ^= b
    if len(raw) != 35 or raw[:2] != b"\x8b\x01" or parity:
        raise KeysError("not a recovery key (wrong length, prefix or parity)")
    return raw[2:34]


def _hkdf(key: bytes, info: str) -> tuple[bytes, bytes]:
    prk = hmac.new(b"\x00" * 32, key, hashlib.sha256).digest()
    out, block, i = b"", b"", 1
    while len(out) < 64:
        block = hmac.new(prk, block + info.encode() + bytes([i]), hashlib.sha256).digest()
        out += block
        i += 1
    return out[:32], out[32:64]


def _aes_ctr(key: bytes, iv: bytes, data: bytes) -> bytes:
    return AES.new(key, AES.MODE_CTR, initial_value=iv, nonce=b"").encrypt(data)


def _decrypt_secret(key: bytes, name: str, enc: dict) -> str:
    aes_key, mac_key = _hkdf(key, name)
    ct = unb64(enc["ciphertext"])
    if not hmac.compare_digest(hmac.new(mac_key, ct, hashlib.sha256).digest(), unb64(enc["mac"])):
        raise KeysError(f"secret {name}: MAC mismatch (wrong recovery key?)")
    return _aes_ctr(aes_key, unb64(enc["iv"]), ct).decode()


class AccountKeys:
    """Talks to the homeserver as the logged-in device; `olm` is the library's Olm machine."""

    def __init__(self, homeserver: str, user_id: str, device_id: str, token: str,
                 transport: httpx.AsyncBaseTransport | None = None):
        self.user_id, self.device_id = user_id, device_id
        self.http = httpx.AsyncClient(base_url=homeserver.rstrip("/") + "/_matrix/client/v3",
                                      headers={"Authorization": f"Bearer {token}"}, timeout=60,
                                      transport=transport)
        self._ssss: bytes | None = None
        self._ssss_id: str | None = None

    async def close(self) -> None:
        await self.http.aclose()

    async def _get(self, path: str, **params) -> dict | None:
        r = await self.http.get(path, params=params or None)
        if r.status_code == 404:
            return None
        r.raise_for_status()
        return r.json()

    async def _account_data(self, kind: str) -> dict | None:
        return await self._get(f"/user/{quote(self.user_id)}/account_data/{quote(kind)}")

    # ---------------------------------------------------------------- secret storage
    async def unlock(self, recovery_key: str) -> None:
        """Check the recovery key against the default secret-storage key."""
        default = await self._account_data("m.secret_storage.default_key")
        if not default or not default.get("key"):
            raise KeysError("the account has no secret storage: set up recovery in Element first")
        key_id = default["key"]
        desc = await self._account_data(f"m.secret_storage.key.{key_id}") or {}
        if desc.get("algorithm") != "m.secret_storage.v1.aes-hmac-sha2":
            raise KeysError(f"unsupported secret storage algorithm {desc.get('algorithm')!r}")
        key = decode_recovery_key(recovery_key)
        if desc.get("iv") and desc.get("mac"):
            aes_key, mac_key = _hkdf(key, "")
            ct = _aes_ctr(aes_key, unb64(desc["iv"]), b"\x00" * 32)
            if not hmac.compare_digest(hmac.new(mac_key, ct, hashlib.sha256).digest(), unb64(desc["mac"])):
                raise KeysError("the recovery key does not match the account's secret storage")
        self._ssss, self._ssss_id = key, key_id

    async def secret(self, name: str) -> str:
        if self._ssss is None:
            raise KeysError("secret storage is locked")
        data = await self._account_data(name)
        enc = ((data or {}).get("encrypted") or {}).get(self._ssss_id)
        if not enc:
            raise KeysError(f"secret {name} is not in secret storage")
        return _decrypt_secret(self._ssss, name, enc)

    # ---------------------------------------------------------------- cross-signing
    async def own_keys(self) -> dict:
        r = await self.http.post("/keys/query", json={"device_keys": {self.user_id: [self.device_id]}})
        r.raise_for_status()
        return r.json()

    async def self_signed(self) -> bool:
        """This device carries a signature by the account's current self-signing key."""
        q = await self.own_keys()
        ssk = (q.get("self_signing_keys") or {}).get(self.user_id) or {}
        dev = ((q.get("device_keys") or {}).get(self.user_id) or {}).get(self.device_id) or {}
        sigs = (dev.get("signatures") or {}).get(self.user_id) or {}
        return any(f"ed25519:{k}" in sigs for k in (ssk.get("keys") or {}).values())

    async def sign_device(self) -> bool:
        """Sign this device with the self-signing key from secret storage. False: already signed."""
        q = await self.own_keys()
        ssk_pub = next(iter((((q.get("self_signing_keys") or {}).get(self.user_id) or {})
                            .get("keys") or {}).values()), None)
        dev = ((q.get("device_keys") or {}).get(self.user_id) or {}).get(self.device_id)
        if not ssk_pub:
            raise KeysError("the account has no self-signing key: set up recovery in Element first")
        if not dev:
            raise KeysError("this device's keys are not on the server yet")
        if f"ed25519:{ssk_pub}" in ((dev.get("signatures") or {}).get(self.user_id) or {}):
            return False
        signer = SigningKey(unb64(await self.secret("m.cross_signing.self_signing")))
        if b64(bytes(signer.verify_key)) != ssk_pub:
            raise KeysError("the self-signing key in secret storage is not the account's current one")
        body = {k: v for k, v in dev.items() if k not in ("signatures", "unsigned")}
        sig = b64(signer.sign(canonical(body)).signature)
        body["signatures"] = {self.user_id: {f"ed25519:{ssk_pub}": sig}}
        r = await self.http.post("/keys/signatures/upload", json={self.user_id: {self.device_id: body}})
        r.raise_for_status()
        if (r.json().get("failures") or {}):
            raise KeysError(f"the server refused the device signature: {r.json()['failures']}")
        return True

    # ---------------------------------------------------------------- key backup
    async def backup(self):
        """(version, PkDecryption) of the account's current backup, or None if there is none."""
        import vodozemac
        info = await self._get("/room_keys/version")
        if not info:
            return None
        if info.get("algorithm") != BACKUP_ALGORITHM:
            raise KeysError(f"unsupported backup algorithm {info.get('algorithm')!r}")
        secret = unb64(await self.secret("m.megolm_backup.v1"))
        dec = vodozemac.PkDecryption.from_key(vodozemac.Curve25519SecretKey.from_bytes(secret))
        if dec.public_key.to_base64() != (info.get("auth_data") or {}).get("public_key"):
            raise KeysError("the backup key in secret storage does not match the current backup")
        return info["version"], dec

    async def restore(self, olm, version: str, dec, room_id: str | None = None) -> int:
        """Import the backed-up room keys this device lacks. Returns how many were imported."""
        import vodozemac
        from nio.crypto.olm_machine import Olm
        path = f"/room_keys/keys/{quote(room_id)}" if room_id else "/room_keys/keys"
        data = await self._get(path, version=version) or {}
        rooms = {room_id: data} if room_id else (data.get("rooms") or {})
        n = 0
        for rid, room in rooms.items():
            for sid, row in (room.get("sessions") or {}).items():
                sd = row.get("session_data") or {}
                try:
                    msg = vodozemac.Message.from_base64(sd["ciphertext"], sd["mac"], sd["ephemeral"])
                    s = json.loads(dec.decrypt(msg))
                except Exception as e:                   # noqa: BLE001 -- one bad row must not stop the rest
                    log.warning("matrix backup: session %s did not decrypt (%s)", sid[:8], type(e).__name__)
                    continue
                if s.get("algorithm") != MEGOLM:
                    continue
                held = olm.inbound_group_store.get(rid, s["sender_key"], sid)
                if held and held.first_known_index <= int(row.get("first_message_index") or 0):
                    continue                             # ours already reads at least as far back
                session = Olm._import_group_session(s["session_key"], (s.get("sender_claimed_keys") or {}).get("ed25519", ""),
                                                    s["sender_key"], rid, s.get("forwarding_curve25519_key_chain") or [])
                if session and olm.inbound_group_store.add(session):
                    olm.save_inbound_group_session(session)
                    n += 1
        return n

    async def upload(self, olm, version: str, dec, sessions) -> int:
        """Back up room keys (nio InboundGroupSessions) to the account's backup."""
        import vodozemac
        enc = vodozemac.PkEncryption.from_key(dec.public_key)
        rooms: dict = {}
        for s in sessions:
            plain = {"algorithm": MEGOLM, "sender_key": s.sender_key,
                     "sender_claimed_keys": {"ed25519": s.ed25519},
                     "forwarding_curve25519_key_chain": s.forwarding_chain or [],
                     "session_key": s.export_session(s.first_known_index)}
            m = enc.encrypt(json.dumps(plain).encode())
            rooms.setdefault(s.room_id, {"sessions": {}})["sessions"][s.id] = {
                "first_message_index": s.first_known_index,
                "forwarded_count": len(s.forwarding_chain or []),
                "is_verified": False,
                "session_data": {"ephemeral": b64(m.ephemeral_key), "ciphertext": b64(m.ciphertext),
                                 "mac": b64(m.mac)}}
        if not rooms:
            return 0
        r = await self.http.put("/room_keys/keys", params={"version": version}, json={"rooms": rooms})
        r.raise_for_status()
        return sum(len(v["sessions"]) for v in rooms.values())
