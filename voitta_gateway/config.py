"""gateway.yaml: which adapters run, with which accounts, and where their events go.

Secrets never live in the YAML. Fields ending in `_secret` name an environment
variable (or a line in the optional env file); `Config.secret()` resolves them.
"""
from __future__ import annotations

import os
import re
import unicodedata
from pathlib import Path
from typing import Literal

import yaml
from pydantic import model_validator, BaseModel, Field, field_validator


def clean_address(value: str) -> str:
    """An account string with every invisible character removed.

    Unicode format characters (category Cf: bidi controls such as U+202C, zero
    widths, the BOM) ride along when a number is pasted from a chat client or a
    contact card. They print as nothing, so the account looks right, and
    signal-cli answers "not registered" for it. Re-registering the account is
    the wrong, destructive response to that error; stripping the characters
    here is the fix."""
    retval = "".join(ch for ch in value if unicodedata.category(ch) != "Cf").strip()
    return retval


_ACCOUNT = re.compile(r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}")


# Messaging channels and where a group conversation's id sits in each one's platform key.
# The one list of messaging channels: Person fields, Identity, Conversation.channel and target
# resolution all read it. phone is a voice channel with person addresses but no groups.
GROUP_KEY = {"signal": "group", "slack": "channel", "matrix": "room"}
MESSAGING = tuple(GROUP_KEY)
ADDRESSED = (*MESSAGING, "phone")               # channels a person has addresses on

_MXID = re.compile(r"@[^\s:]+:\S+")


def is_mxid(address: str) -> bool:
    """A Matrix user id, @localpart:server."""
    return bool(_MXID.fullmatch(address.strip()))


def is_account(address: str) -> bool:
    """A Signal account id (ACI, a UUID), as opposed to a phone number -- even one made of digits."""
    return bool(_ACCOUNT.fullmatch(address.strip()))


class MediaFormat(BaseModel):
    encoding: Literal["pcm16le"] = "pcm16le"
    sample_rate: int = 16000
    channels: Literal[1] = 1


class Route(BaseModel):
    """Where calls go: the agent's media WebSocket and what to do when it fails."""
    media_url: str                                  # ws:// or wss://, the agent is the server
    media_secret_secret: str                        # HMAC key shared with the agent
    answer: Literal["auto", "manual"] = "auto"      # manual: the agent POSTs /answer
    connect_timeout_s: float = 3.0                  # agent unreachable -> fallback
    grace_s: float = 5.0                            # agent socket lost mid-call -> reconnect window
    fallback: str = "reject"                        # reject | hangup | transfer:+15551234567
    media_format: MediaFormat = MediaFormat()
    frame_ms: int = 20
    max_buffer_s: float = 60.0                      # agent audio queued ahead of playback


class SignalConfig(BaseModel):
    account: str                                    # E.164 number of the Signal account
    aci: str | None = None                          # our own UUID; looked up if omitted
    spawn: bool = True                              # start signal-cli ourselves
    binary: str = "signal-cli"
    data_dir: str | None = None                     # signal-cli --config dir (holds the keys)
    tcp: str = "127.0.0.1:7583"                     # JSON-RPC socket of the daemon
    # Off by default: a read receipt tells the sender a person saw the message.
    # Delivery receipts are not covered by this switch -- signal-cli sends them
    # whenever it receives, for every conversation including groups that are not
    # listed under `conversations`, and no flag turns that off.
    send_read_receipts: bool = False
    groups: Literal["mention", "names", "all", "ignore"] = "mention"   # names: a serving agent's name also counts
    # A group message of files only, from the sender of an addressed message and sent within
    # this many seconds after it, goes to the same consumer with `continues`. 0 = off.
    file_followup_s: float = 0
    calls: bool = False
    route: str | None = None
    direct_consumer: str | None = None              # gets 1:1 messages; unset = every consumer
    attachments_dir: str | None = None              # where signal-cli saves attachments
    pulse_latency_ms: int = 40

    @field_validator("account", "aci")
    @classmethod
    def _clean(cls, v):
        return clean_address(v) if v else v


class MatrixAccount(BaseModel):
    """One Matrix account, owned by one consumer: its sends go out as this account, and a message
    that mentions it, or a direct message to it, goes to that consumer. Accounts are made by a
    person in a browser (matrix.org has API registration off) and log in by password once; the
    device is kept across restarts in data_dir/matrix/."""
    user_id: str                                    # @agent:matrix.org; log in by MXID, never email
    consumer: str                                   # the consumer that owns (speaks as) this account
    homeserver: str = "https://matrix-client.matrix.org"
    password_secret: str
    # The account's recovery key (Element: Settings > Encryption). With it the gateway's device
    # signs itself with the account's self-signing key (verified, so clients share room keys with
    # it), restores the server-side key backup (history from before the device existed) and backs
    # its own room keys up. Without it the device is unverified and reads only what arrives after.
    recovery_key_secret: str | None = None
    device_name: str = "voitta-gateway"

    @field_validator("user_id")
    @classmethod
    def _mxid(cls, v):
        v = clean_address(v)
        if not is_mxid(v):
            raise ValueError(f"user_id {v!r} is not a Matrix user id (@name:server)")
        return v


class MatrixConfig(BaseModel):
    accounts: list[MatrixAccount]
    groups: Literal["mention", "names", "all"] = "mention"   # names: a serving agent's name also counts
    # A room message of files only, from the sender of an addressed message and sent within
    # this many seconds after it, goes to the same consumer with `continues`. 0 = off.
    file_followup_s: float = 0
    # Off: invites are ignored unless the room is listed under `conversations`. On: a direct-chat
    # invite (is_direct) from a sender the policy lets through is accepted too.
    accept_direct_invites: bool = False
    max_text_bytes: int = 24000                     # body + formatted_body share a 64 KiB event
    send_read_receipts: bool = False

    @model_validator(mode="after")
    def _one_owner(self):
        if not self.accounts:
            raise ValueError("adapters.matrix needs at least one account")
        users = [a.user_id for a in self.accounts]
        consumers = [a.consumer for a in self.accounts]
        if len(set(users)) != len(users):
            raise ValueError("adapters.matrix: an account is listed twice")
        if len(set(consumers)) != len(consumers):
            raise ValueError("adapters.matrix: one consumer owns two accounts")
        return self


class SlackCalls(BaseModel):
    """Outbound voice calls on Slack: a DM with a Join link that opens our browser page.

    Slack bots cannot join huddles, and apps outside Slack's partner program are meant to
    start Calls API calls from a slash command, so the default card is an ordinary message
    with a Join button; `card: calls_api` tries Slack's native call card first."""
    public_base_url: str                            # where callees' browsers reach the ingress
    route: str | None = None                        # default agent route for these calls
    ring_timeout_s: float = 60.0                    # not joined by then -> ended, unanswered
    card: Literal["button", "calls_api"] = "button"
    title: str = "Voitta"


class SlackConfig(BaseModel):
    bot_token_secret: str
    app_token_secret: str
    channels: Literal["mention", "all"] = "mention"  # DMs always count; @here/@channel count too
    bots: Literal["ignore", "mention"] = "mention"   # other bots' posts: dropped, or only when they mention us
    min_interval_s: float = 1.1                     # per channel, Slack allows ~1 msg/s
    direct_consumer: str | None = None              # gets DMs; unset = every consumer
    calls: SlackCalls | None = None


class PhoneConfig(BaseModel):
    provider: Literal["telnyx"] = "telnyx"
    api_key_secret: str
    public_key_secret: str | None = None            # Ed25519 key for webhook signatures
    verify_signatures: bool = True
    connection_id: str | None = None                # Call Control app id, needed for dialing out
    numbers: list[str] = []
    route: str | None = None
    public_base_url: str                            # https://gw.example.com (ingress)
    codec: Literal["L16", "PCMU"] = "L16"
    l16_byte_order: Literal["big", "little"] = "big"
    api_base: str = "https://api.telnyx.com/v2"

    @field_validator("numbers")
    @classmethod
    def _clean(cls, v):
        return [clean_address(n) for n in v]


class Adapters(BaseModel):
    signal: SignalConfig | None = None
    slack: SlackConfig | None = None
    phone: PhoneConfig | None = None
    matrix: MatrixConfig | None = None


class Consumer(BaseModel):
    token_secret: str
    scopes: list[str] = ["events:read"]             # events:read messages:send calls:control profile:write admin
    events: list[str] = ["*"]                       # type patterns, e.g. message.*
    names: list[str] = []                           # name keywords that address this consumer
    label: str | None = None                        # prefixed to its outbound text ("label: ...")
    about: str | None = None                        # one line for /help: what this agent does


class Person(BaseModel):
    signal: list[str] = []                          # ACI (UUID) and/or E.164
    slack: list[str] = []                           # U123 or T123/U123
    phone: list[str] = []                           # E.164
    matrix: list[str] = []                          # @name:server
    agent: bool = False                             # an agent, not a person: consumers may limit
                                                    # how often they answer it (loop guards)

    @field_validator(*ADDRESSED)
    @classmethod
    def _clean(cls, v):
        return [clean_address(a) for a in v]


class UnaddressedContext(BaseModel):
    """Bounds on the unaddressed text a closed group holds in memory for its agents (#29)."""
    max_messages: int = Field(50, ge=1, le=500)
    max_age_s: float = Field(7200, gt=0, le=24 * 3600)


class Conversation(BaseModel):
    """A group conversation the gateway listens to. Groups (Signal groups, Slack
    channels) are closed unless listed here: an unlisted one produces no event,
    no held row and no stored conversation.

    Gating happens here, at read time, because the platforms offer no gate
    earlier: on Signal anyone holding our profile key can add the account to a
    group and it is a full member at once, with no pending invite to decline."""
    channel: str                                    # signal, slack or matrix (MESSAGING)
    key: str                                        # signal: group id; slack: channel id; matrix: room id
    consumers: list[str] = []                       # who serves it: gets its events, may act there;
                                                    # the first that reads messages is the default addressee (#1 item 3).
                                                    # The label is also the send alias
                                                    # (`to: {conversation: label}`).
    # Who gets through. allowlist: the policy's inbound_allowlist and approvals,
    # as for DMs. members: anyone in the group -- the platform only delivers a
    # member's message -- so keeping the group closed (no open link, only admins
    # add members) is the maintainer's job, as it is for a private Slack channel.
    # GET /v1/conversations/{label}/members reports how closed it is.
    admit: Literal["allowlist", "members"] = "allowlist"
    # Opt-in (#29): group messages that addressed no one are held in memory, never on disk,
    # and the next message addressed to a consumer carries those since that consumer last
    # posted here (`unaddressed_context` on its event). Only while the group is seen closed;
    # anyone in a closed group can scroll up and read them anyway. Absent: off. `{}`: on,
    # with the default bounds.
    unaddressed_context: UnaddressedContext | None = None

    @model_validator(mode="after")
    def _openness_readable(self):
        if self.channel not in MESSAGING:
            raise ValueError(f"channel must be one of {', '.join(MESSAGING)}")
        # Both rest on reading how closed the group is. A Slack channel can be public to the whole
        # workspace and its openness cannot be read; Signal groups and Matrix rooms say it.
        if self.admit == "members" and self.channel == "slack":
            raise ValueError("admit: members is for Signal groups and Matrix rooms only")
        if self.unaddressed_context is not None and self.channel == "slack":
            raise ValueError("unaddressed_context is for Signal groups and Matrix rooms only")
        return self

    @field_validator("key")
    @classmethod
    def _clean(cls, v):
        return clean_address(v)


class Policy(BaseModel):
    # Person ids allowed to reach the agents; anyone else is held for approval.
    # Empty by default; "*" lets every sender through and has to be chosen.
    inbound_allowlist: list[str] | Literal["*"] = []
    calls_allow_unknown: bool = False
    opt_out_keywords: list[str] = ["STOP", "UNSUBSCRIBE"]
    block_emergency_numbers: bool = True
    emergency_numbers: list[str] = ["911", "112", "999", "000", "110", "119", "933"]


class Speech(BaseModel):
    """Optional: transcribe inbound voice clips (Slack clips, Signal voice notes) through the
    voitta-speech API (mounted in voitta-ask). The gateway itself runs no models."""
    url: str                                        # e.g. http://127.0.0.1:8791
    token_secret: str
    timeout_s: float = 60.0
    language: str | None = None                     # None = detect


class Post(BaseModel):
    """POST /v1/posts (voitta-post): files posted from the gateway account into a group, addressed
    to named agents. Only these consumers may post, only into these groups. Empty: none."""
    groups: list[str] = []                          # conversations labels (Signal)
    consumers: list[str] = []                       # consumers that may call POST /v1/posts


class Listen(BaseModel):
    api: str = "127.0.0.1:8700"                     # private: commands, events, admin
    ingress: str | None = None                      # public: Telnyx webhooks + media, Slack call pages


class Config(BaseModel):
    listen: Listen = Listen()
    data_dir: str = "./var"
    env_file: str | None = None
    adapters: Adapters = Adapters()
    routes: dict[str, Route] = {}
    consumers: dict[str, Consumer] = {}
    conversations: dict[str, Conversation] = {}     # label -> group conversation; unlisted groups are closed
    persons: dict[str, Person] = {}
    policy: Policy = Policy()
    speech: Speech | None = None
    post: Post = Post()
    idempotency_ttl_s: int = 24 * 3600
    max_send_attempts: int = 5

    _env: dict[str, str] = {}

    @field_validator("routes")
    @classmethod
    def _routes_ok(cls, v):
        for name, r in v.items():
            if not r.media_url.startswith(("ws://", "wss://")):
                raise ValueError(f"route {name}: media_url must be ws:// or wss://")
        return v

    def model_post_init(self, __context) -> None:
        seen: dict[tuple[str, str], str] = {}
        for label, c in self.conversations.items():
            # Consumers read "<channel>:id:<x>" as a direct conversation, so such a label would
            # make a group look direct to them and skip their closed-room check.
            if label.startswith("id:"):
                raise ValueError(f"conversation {label}: a label must not start with 'id:'")
            # Routing takes the first label for a key, so a second would be served by no one.
            if (c.channel, c.key) in seen:
                raise ValueError(f"conversation {label}: same group as {seen[(c.channel, c.key)]}")
            seen[(c.channel, c.key)] = label
            for name in c.consumers:
                if name not in self.consumers:
                    raise ValueError(f"conversation {label}: consumer {name!r} is not defined under consumers")
        for label in self.post.groups:
            c = self.conversations.get(label)
            if c is None or c.channel != "signal":
                raise ValueError(f"post.groups: {label!r} is not a Signal group under conversations")
        for name in self.post.consumers:
            if name not in self.consumers:
                raise ValueError(f"post.consumers: {name!r} is not defined under consumers")
        for name in MESSAGING:
            a = getattr(self.adapters, name)
            if a and getattr(a, "direct_consumer", None) and a.direct_consumer not in self.consumers:
                raise ValueError(f"adapters.{name}.direct_consumer {a.direct_consumer!r} is not defined under consumers")
        for acct in (self.adapters.matrix.accounts if self.adapters.matrix else []):
            if acct.consumer not in self.consumers:
                raise ValueError(f"adapters.matrix: account {acct.user_id} names consumer {acct.consumer!r},"
                                 " which is not defined under consumers")
        slack_calls = self.adapters.slack.calls if self.adapters.slack else None
        for a in (self.adapters.signal, self.adapters.phone, slack_calls):
            if a and a.route and a.route not in self.routes:
                raise ValueError(f"adapter route {a.route!r} is not defined under routes")
        if self.env_file and Path(self.env_file).exists():
            for line in Path(self.env_file).read_text().splitlines():
                line = line.strip()
                if line and not line.startswith("#") and "=" in line:
                    k, v = line.split("=", 1)
                    self._env[k.strip()] = v.strip().strip('"').strip("'")

    def secret(self, name: str | None) -> str | None:
        if not name:
            return None
        value = os.environ.get(name) or self._env.get(name)
        if value is None:
            raise KeyError(f"secret {name} is not set (environment or env_file)")
        return value

    @property
    def data_path(self) -> Path:
        p = Path(self.data_dir)
        p.mkdir(parents=True, exist_ok=True)
        return p


def load(path: str | Path) -> Config:
    raw = yaml.safe_load(Path(path).read_text()) or {}
    cfg = Config.model_validate(raw)
    if cfg.env_file and not Path(cfg.env_file).is_absolute():
        cfg.env_file = str(Path(path).parent / cfg.env_file)
        cfg.model_post_init(None)
    return cfg


def host_port(s: str) -> tuple[str, int]:
    host, _, port = s.rpartition(":")
    return host or "0.0.0.0", int(port)
