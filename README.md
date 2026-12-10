# voitta-gateway

One API in front of Signal, Slack and the phone network for Voitta agents.
Design, status and POC results: [docs/out/voitta-gateway.docx](docs/out/voitta-gateway.docx).
Formal API: [spec/](spec/) (OpenAPI 3.1 for the REST APIs, AsyncAPI 3.1 for events and media).

**Status (8 Nov 2026):** outbound Signal calls and voitta-ask work live on the POC host; messaging,
Slack, inbound calls and the phone (Telnyx) path are built and tested against simulators.

```
Signal  ─┐                    ┌─ REST commands      (send, react, call, answer, hangup…)
Slack   ─┼─ voitta-gateway ───┼─ event stream       (SSE / polling, replay by id)
Phone   ─┘   (one process)    └─ media WebSocket    (per call; the gateway connects to the agent)
```

| Channel | Messaging | Voice |
|---|---|---|
| Signal | signal-cli JSON-RPC daemon | signal-call-tunnel + PulseAudio (experimental, Linux; not in the default image) |
| Slack | Socket Mode (watchdog, blocks, buttons, history) | voice clips -> transcripts; outbound calls via a browser join page |
| Phone | — | Telnyx Call Control + media streaming, L16 16 kHz |

## If you arrived here cold

A program that should be reachable on Signal, on Slack and by telephone
otherwise has to learn three transports: a signal-cli daemon it must own
exclusively, a Socket Mode websocket, and a telephony provider's call-control
and media protocol. Each has its own identity model, its own idea of a
conversation, and its own failure modes. Nothing about any of that is specific
to the program.

So this is one process that owns the three, and one HTTP API in front of them.
A program sends by posting a message and receives by reading an event stream;
a voice call arrives as a media websocket carrying audio frames. The envelope
is the same whichever channel it came from, which is what lets the same program
answer a Signal group, a Slack thread and a phone call without a branch per
channel.

**Who it is for.** Anyone with a long-running program -- an assistant, a bot, a
monitor, an on-call responder -- that people should be able to reach the way
they already talk to each other, rather than through a web app you would also
have to build. The program can be a service, or it can be a short-lived process
that wakes up, polls for what happened and exits; both are first-class, and
[Consumer contract](#consumer-contract) says what each owes the gateway.

**What it is not.** Not a bot framework and not an agent: it holds no
conversation state beyond routing and the event log, and it decides nothing
about what to say. It renders no Markdown and splits no messages -- text is
final when it reaches the gateway. And it is not multi-tenant hosting: one
deployment owns its accounts, because a Signal account admits exactly one
process at a time.

**Several programs can share one account.** That is the part most people
arrive needing: [Several agents on one account](#several-agents-on-one-account)
covers how a group message, a DM or a reply is routed to one of them rather
than broadcast to all.

## Run it

```bash
uv venv && uv pip install -e ".[dev]"
cp gateway.example.yaml gateway.yaml && cp .env.example .env    # fill both in
voitta-gateway -c gateway.yaml
python examples/echo_agent.py                                   # a voice agent to route calls to
```

Production is one Linux host via [deploy/](deploy/) (Docker Compose: gateway + signal-cli +
PulseAudio in one container, Caddy for the public ingress). Signal voice calls need
signal-call-tunnel, which only the `with-signal-calls` build target includes; it is experimental.
The tunnel is built against RingRTC >= 2.72 with the patches in `deploy/tunnel/` (see the
Dockerfile header).
First live tests: [docs/SPIKE.md](docs/SPIKE.md).

The service needs the `service` extra (FastAPI, uvicorn): `pip install "voitta-gateway[service]"`.
`[dev]` includes it.

## Embed it (library mode)

One long-running agent that owns its own identities can run the same core in-process,
with no HTTP listener and without the `service` extra:

```python
from voitta_gateway import embed

gw = embed.build("gateway.yaml", consumer="leads")    # or a Config
gw.on_event(handler, types=["message.*"], after="now") # async handler(event), same CloudEvents envelope
await gw.start()
gw.send({"to": {"conversation_id": cid}, "parts": [{"type": "text", "text": "hi"}]})  # POST /v1/messages body
await gw.stop()
```

`app.build` (the service) and `embed.build` share one builder (`build.build_gateway`).
Events come from the same persisted log, so `after=<event id>` resumes where a previous run
stopped. Adapters that need public HTTP (`adapters.phone`, Slack calls) are service-only and
refused at build time. **One owner per identity** holds in both shapes: an embedded gateway
runs its account's signal-cli and its Slack app's Socket Mode connection, so no other process
(service or library) may use either. Example: [examples/embedded_echo.py](examples/embedded_echo.py).

## voitta-ask: call someone, read a text, get the answer as text

A voice agent behind the gateway ([voitta_ask/](voitta_ask/), API in
[spec/ask.openapi.yaml](spec/ask.openapi.yaml)). Piper speaks the text; faster-whisper transcribes the answer.

```bash
uv pip install -e ".[ask]"
voitta-ask -c ask.yaml                     # route "ask" in gateway.yaml points at its /media
ASK_TOKEN=... python examples/ask.py +15551112222 "Will you join the review at ten?"
```

## voitta-post: post files to a group, addressed to agents

A local tool that wants agents to look at something (a comic, a screenshot) calls
`POST /v1/posts`, or `voitta-post`, which uploads the files and makes that call. The gateway
posts from its own account. An agent on another Signal account is @-mentioned. The gateway
drops its own account's messages before routing, so its own consumers never see the post
itself. Each consumer named gets it as its own `message.received` instead, under the post's
`message_id`, with sender `{"kind": "tool", "id": <calling consumer>}`. It never looks like a
person.

```bash
export VOITTA_POST_TOKEN=...            # the calling consumer's token (messages:send)
voitta-post send --group test-group --to some-agent --to ada \
    --title "page 3, second pass" page1.png page2.png
# {"message_id": "msg_...", "status": "queued", "group": "test-group", "mentioned": 1, "delivered_to": ["ada"]}
```

Held tight, by the gateway:

- Only consumers under `post.consumers`, only into groups under `post.groups` (both empty by
  default: nothing), and only while the group is closed (no group link, only admins add members).
- `to` is a `persons` entry, agent or person (mentioned), or a consumer serving the group (its
  first `names` keyword goes in the text, and it gets the event). No group ids or account ids in
  the request.
- The text has a fixed shape: the addressing, then an optional one-line title of at most 100
  characters. There is no free text, and a title that says approve or deny is refused, so a post
  no one looked at cannot resolve an agent's parked command.
- Agents see neutral file names (`1.png`, `2.png`, ...), not the uploaded ones.

## API (private listener, `Authorization: Bearer <consumer token>`)

```
GET  /v1/health · /v1/channels · /v1/conversations · /v1/identities/{person_id}
                                      (/v1/channels also carries gateway_version, for a consumer's minimum)
POST /v1/messages                     {to, parts[], reply_to?, idempotency_key?} -> 202 queued
POST /v1/messages/{id}/edit|delete|reactions
POST /v1/conversations/{id}/typing    {on}
GET  /v1/conversations/{id}/history  ?thread=<message_id>&limit=25   (Slack)
                                      ?before=<message_id>&since=<iso>&limit=200 (Signal)
POST /v1/attachments                  raw body (+ X-Filename)  ·  GET /v1/attachments/{id}
GET  /v1/events                       SSE; resume with Last-Event-ID or ?after=evt_N (after=now)
GET  /v1/events/poll                  ?after=&types=message.*,call.*&wait=10
POST /v1/calls                        {to: "+1…" | {person_id}, via: phone|signal, route?} -> 202
POST /v1/calls/{id}/answer|reject|hangup|dtmf|transfer
GET  /v1/held · POST /v1/held/{id}/approve|discard · GET/DELETE /v1/optouts   (admin)
```

- **Replies go back where the message came from**: `to: {conversation_id}`. `to: {person_id}` is
  only for conversations the agent starts; the gateway then picks a channel.
- **Idempotency**: derive the key from the event you're answering (`reply:evt_42`); events are
  delivered at least once.
- **Events** are CloudEvents 1.0: `type` like `ai.voitta.message.received.v1`, `time` = when it
  happened on the platform, `ingesttime` = when the gateway got it, `seq` = per conversation.
  Types: `message.received|status|edited|deleted|held`, `reaction.added|removed`,
  `contact.opted_out|opted_in`, `call.ringing|answered|dtmf|state|transferred|ended`,
  `channel.up|down`, `operation.done|failed`.
- **Read the event stream after every send.** `202 queued` means accepted, not sent: the outcome
  arrives later as `message.status` (`sent`, or `failed` with an error). A consumer that runs and
  exits finds its own failures on its next poll, so it persists `next` on every 200, even when
  `events` is empty (on a shared account most events belong to other consumers).
- **Policy lives here**: unknown senders are held (no content in the event) until approved;
  `STOP` opts out; calls to emergency numbers are refused.
- **Closed by default**: `policy.inbound_allowlist` is empty, so every sender is held until
  listed or approved; groups and Slack channels produce nothing unless listed under
  `conversations`, and from then on leave nothing in the gateway's store: no raw envelope,
attachment, conversation, held row or event. Unlisting a group stops new storage and drops
its unprocessed envelopes; what was stored while it was listed stays (signal-cli's own
attachment directory is outside the gateway's reach;
gating happens at read time because Signal offers none earlier: anyone
  holding the account's profile key can add it to a group as a full member);
  `send_read_receipts` is off. Delivery receipts are not affected: signal-cli sends them for
  everything it receives, listed or not. Account strings in the config (Signal account,
  phone numbers, person addresses, conversation keys) are stripped of invisible Unicode
  format characters when loaded; a pasted number carrying U+202C otherwise makes
  signal-cli report "not registered", and re-registering is the wrong fix.

## Several agents on one account

One Signal account (or Slack app) can serve several consumers. `conversations:` maps each group
to the consumers that serve it (the first that reads messages is the default); its label is also
the alias they send to, so group ids stay in gateway.yaml. A consumer finds its labels with
`GET /v1/conversations`. DMs go to the adapter's `direct_consumer`.

```yaml
consumers:
  shmobster: {token_secret: TOKEN_SHMOBSTER, scopes: [events:read, messages:send], names: [ada], label: Ada,
              about: "general assistant"}
  leads:     {token_secret: TOKEN_LEADS,     scopes: [events:read, messages:send], names: [leadbot]}
conversations:
  team: {channel: signal, key: "<group-id>", consumers: [leads, shmobster]}
adapters:
  signal: {account: "+15550001111", direct_consumer: shmobster}
```

- **Who gets an inbound event** (`addressed_to`): the consumer that sent the message it quotes,
  reacts to or edits; else the consumer whose name keyword is in the text (whole word, `@`
  optional); else the conversation's default. Only consumers that read messages (their `events`
  match `message.received`) are routed to: a quote of a send-only consumer's post (a digest)
  falls through to the name, then the first reading consumer. Only that consumer's stream carries it; admin tokens
  see everything. `message.status` and `operation.*` go to the consumer that sent the message.
- **Where a consumer may act**: sends, reactions, typing and history need a conversation the
  consumer serves; edits and deletes, also that it sent the message. Admin tokens are exempt.
- **`label`** is prefixed to the consumer's text (`Ada: ...`), so people can tell agents apart.
- **Groups that admit their members (Signal only).** `admit: members` on a conversation lets
  every member's message through without the inbound allowlist, but only while the group was
  last seen closed (re-read in the background every 30 s, one group at a time, which makes
  signal-cli refresh it from the server; a read older than 90 s counts as unknown). Messages
  replayed at startup, and any in the second or two before the first read after signal-cli
  connects, go to the allowlist. A group that is open, or whose state cannot be read, falls back
  to the allowlist for every consumer. signal-cli drops group messages from non-members as far
  as its own copy of the group knows; keeping the group closed is the maintainer's job. `GET /v1/conversations/{label}/members` (for consumers serving it) lists the
  members -- account id, admin, `person_id` and `agent` from `persons`, never a profile name --
  and says whether the group is `open`: a group link is on (signal-cli cannot tell whether it
  needs approval), or members other than admins can add members. A consumer can refuse to serve
  an open group. `persons` entries take `agent: true` for other agents, so a consumer can limit
  how often it answers them.
- **What was said before the agent was asked (Signal only, opt-in).** A group message that
  addresses no one reaches no agent, so "@ada see above" finds nothing above. With
  `unaddressed_context: {}` on a conversation (bounds `max_messages`, default 50, and
  `max_age_s`, default 7200), the gateway holds that text in memory while the group is seen
  closed (re-read like `admit: members`, every 30 s), and the next `message.received` addressed
  to a consumer carries `unaddressed_context`: the messages since that consumer last posted in
  the group, oldest first, each `{message_id, time, sender, person_id, parts, mentions}` like a
  recorded history row, text parts only. Anyone in a closed group can scroll up to read them.
  The text is never written down: not in the database, not in the stored event (the field is
  added as each event is delivered, to its addressee's stream only, never to admin tokens), not in
  a log, so a restart forgets it. An open group, or one whose state cannot be read, holds
  nothing and drops what it held. A row goes to a consumer once; edits and deletes change or
  remove it; senders who would be held are not kept; a member the gateway saw join after a
  message does not get that message. `history` stays words-free for this chatter.
- **`/help`.** On a shared account one sender name hides several agents, so the gateway answers
  a message that is exactly `/help` itself, from senders it lets through: the agents serving that
  conversation, each with its `about` line and how to reach it, then "Say /help <agent-name> to
  describe an agent." It reaches no agent as a message (both stay in Signal's recorded history,
  and "@account /help" counts too). If the reply cannot be sent (an opted-out DM, over the size
  limit) the message goes on to the agent as usual. `/help <name>` (a consumer's name keyword, `label` or key)
  goes to that agent as a message addressed to it, so the agent describes itself; an agent that
  does not read messages is described by the gateway from its `about`. The gateway's own replies
  and their status events go to admin tokens only.
- **Reaching an agent in a group.** Under `groups: mention` (the default) a group message reaches
  an agent only if it @mentions the shared account or quotes one of its messages. Under
  `groups: names` a serving agent's name keyword also counts ("ada, what's next?"), so people can
  address an agent by the name it signs with rather than by the account's profile name. The name
  must stand as a word said to someone: inside a URL, path, `#tag`, `host:port` or a hyphenated
  or dotted name it does not count. A sentence that names the agent ("ada's build broke") does
  reach it: names mode cannot tell talking about an agent from talking to it. Other chatter
  still reaches no one, and a group whose entry
  names no `consumers` has no names to match.
- **A picture right behind the text (Signal, opt-in).** A sender often sends the text, then the
  picture as its own message a moment later, and that message mentions no one. With
  `file_followup_s: 5` under `adapters.signal`, a group message of files only, from the sender of
  an addressed message and sent within 5 s after it (by the sender's own timestamps), goes to the
  same consumer (or consumers) as its own `message.received`, with `continues` naming the
  addressed message.
  Later files, or files from anyone else, stay unaddressed. Off (0) by default. Consumers that
  do not know `continues` see a file-only addressed message.
- **DMs** go to the consumer that last sent into that conversation, else `direct_consumer`. Any
  consumer may start a DM that has no messages yet; only the consumers serving a DM act in it.
  An operator's admin send does not take a DM or a thread over. One person is one DM whichever
  address reaches them: a send by number joins the DM their messages arrive in (by ACI) when
  `persons` lists both, or once signal-cli has reported their number on an inbound message.
  Edits, deletes and reactions on a person's message go to the consumer that message went to.
- **Calls** are routed by `routes:`, not by this map: give message consumers `events` patterns
  without `call.*`.
- A listed group whose entry names no `consumers`, and DMs with no `direct_consumer` set, reach
  every consumer as before. `message.status` and `operation.*` always go only to the consumer that
  sent the message.

## Consumer contract

- **Text is final when it reaches the gateway.** The consumer renders Markdown and splits; the
  gateway does neither. Signal style ranges go on the text part, `styles: [{start, length, style}]`,
  in UTF-16 code units. A send over `max_text_bytes` (Signal: 2000, in UTF-8 bytes, which is what
  signal-cli measures) is `422 too_long`; past it signal-cli would cut the text and attach the
  rest. Count neither in characters. A consumer `label` is prefixed before the limit is checked,
  and styles are shifted to match. An edit cannot carry files.
- **Run-and-exit consumers poll.** `GET /v1/events/poll?after=<next>` with the cursor kept on disk;
  persisting `next` is the ack. Events are at-least-once with stable ids, and sends take an
  `idempotency_key` (per consumer, 24 h), so a timed-out POST can be retried safely. A consumer
  that must know a send went out before it exits passes `wait_s` (up to 30): 200 once the
  platform took it, 502 `send_failed` if it was refused for good, 202 if still in flight; retry
  a 202 later with the same key and it waits on the same message.
- **Signal messages** carry `timestamp` (the sender's sent timestamp, Signal's id for the message) and `mentions: [{id, start, length,
  self}]` exactly as signal-cli reports them: UTF-16 offsets, one U+FFFC per mention in the text.
  To mention someone, put one U+FFFC in the text and add `mentions: [{id, start, length: 1}]` to
  the text part, with the person's `sender.id` and the U+FFFC's UTF-16 offset; anything else is
  `422 bad_mentions`, because an off-by-one mention tags the wrong person. The label shift applies.
  React, edit or delete by `message_id`; the gateway keeps the platform ids.
- **Signal history** is the gateway's own record (Signal has no history API): the messages it
  delivered as events and the ones it sent, kept current through edits and deletes, from the time
  it started recording. Group chatter that did not address the agent is not kept (see
  `unaddressed_context` above for the in-memory exception). Page back with
  `before=<oldest message_id>`; bound a day with `since=<ISO time>`. Each page is at most 200.
- **Identity**: trust checks key on `sender.id` (an ACI on Signal). `person_id` comes from the
  operator's `persons:` map in gateway.yaml and is for correlation; it is on every message,
  reaction, edit, delete, held and status event (status: the other side of a direct conversation).

## Media protocol `voitta-media/1`

The gateway connects to the route's `media_url` with `?call_id=…&ts=…&sig=…` (HMAC-SHA256 of
`call_id.ts` with the route secret; check it with `voitta_gateway.agent.verify`). JSON text frames:

```
g->a {"event":"connected","protocol":"voitta-media/1","call_id":"call_…"}    while it still rings
g->a {"event":"start","call_id","channel","direction","from","to","person_id",
      "media_format":{"encoding":"pcm16le","sample_rate":16000,"channels":1},"frame_ms":20,
      "capabilities":{"dtmf":true,"transfer":["blind"]}}                       once answered
g->a {"event":"media","seq":17,"ts_ms":340,"payload":"<base64 20 ms>"}
a->g {"event":"media","payload":"<base64, any length>"}                       queued, played in real time
a->g {"event":"mark","name":"m1"}   ->  g->a {"event":"mark","name":"m1","cleared":false|true}
a->g {"event":"clear"}                                                         barge-in
a->g {"event":"hangup","reason":"done"}
g->a {"event":"dtmf","digit":"5"} · {"event":"error","code":"buffer_full",…} · {"event":"stop","reason":…}
```

Audio sent before `start` is dropped. If the agent's socket drops mid-call the gateway
reconnects for `grace_s`, then falls back (hang up or transfer). Pipecat agents use
`voitta_gateway.agent.pipecat.VoittaMediaSerializer` ([examples/pipecat_bot.py](examples/pipecat_bot.py)).

## Slack

App: create it from [deploy/slack-app-manifest.yaml](deploy/slack-app-manifest.yaml) (a separate app from
shmobster), put `SLACK_BOT_TOKEN` / `SLACK_APP_TOKEN` in `.env`.

- **Messaging** over Socket Mode, with shmobster's lessons: a watchdog for sessions that reconnect
  without working, the bot token sent only to `https://*.slack.com`, other bots heard only when they
  mention us (`sender.kind: bot`), `@here` counts as addressed, Block Kit out (`{"type": "blocks"}`
  parts), button clicks in (`interaction.received`), thread history on request.
- **Voice clips** arrive as audio parts with a `transcript`: Slack's own if complete, otherwise from
  voitta-speech (`speech:` in gateway.yaml points at voitta-ask, which serves `/v1/speech/*`).
- **Calls** (`adapters.slack.calls`): `POST /v1/calls {"to": "U…", "via": "slack"}` DMs a card with a
  Join button; the page (served on the ingress) streams the microphone over a WebSocket into the same
  media protocol, so voitta-ask works unchanged. Slack bots cannot join huddles. Needs a public HTTPS
  `public_base_url` (browsers allow the microphone only on https or localhost).

## Tests

```bash
pytest -q        # 46 tests: units, end to end, spec conformance, the Slack join page in headless Chrome
VOITTA_ASK_REAL=run/ask.yaml pytest tests/test_ask_real.py   # real Piper + Whisper (GPU host)
```

The end-to-end tests drive the real adapters over real sockets: a JSON-RPC TCP server standing
in for signal-cli, signed webhooks and a media WebSocket standing in for Telnyx, and both a
scripted agent and the Pipecat example bot on the agent side. Every JSON response, event and
media message they produce is validated against [spec/](spec/), and the routes the code serves
must match the specs exactly.

## v0 limits

- State is SQLite (WAL) in `data_dir`: right for one host; the design doc's Redis/Postgres is the
  scale-out path.
- Not implemented yet: recording, warm transfer and conferences (calls are single-leg), answering
  machine detection, Slack typing (no API), Signal group calls.
