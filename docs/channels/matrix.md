# Matrix

Matrix setup and behaviour for voitta-gateway: making an account, its device and keys, rooms,
what a Matrix message carries, operations, and the library choice. The overview, the
shared-account routing and the consumer contract are in the [README](../../README.md).

**Matrix is a Signal-shaped channel.** Its plumbing is Signal's: an account with one device of its
own, end-to-end encryption with keys on disk, a room whose openness can be read, approvals by
text. Its message features are Slack-grade (formatting, mentions, edits, reactions, threads,
history), carried in the Signal envelope: text parts with UTF-16 `styles` and U+FFFC `mentions`.
Where Signal and Slack differ, the Matrix adapter does what the Signal one does; threads follow
Slack.

## Contents

- [Accounts](#accounts)
- [Configuration](#configuration)
- [Device, verification and key backup](#device-verification-and-key-backup)
- [Rooms](#rooms)
- [Closed rooms](#closed-rooms)
- [Messages](#messages)
- [Operations](#operations)
- [Library](#library)
- [Limits](#limits)

## Accounts

One Matrix account per agent (`@agent:matrix.org`, `@agent2:matrix.org`, ...), each owned by
one consumer. A person makes each account in a browser: matrix.org has API registration off
("Only m.login.application_service registrations are allowed").

1. Create the account in Element (app.element.io) with **email and password**, not "Continue
   with Google" or another SSO button: an SSO account has no password to log in with, and SSO
   derives the username from the email.
2. In Element, Settings > Encryption: set up recovery. Element creates the account's
   cross-signing keys and a server-side key backup, and shows a recovery key (`EsT...`, 48
   characters in groups of four). Keep the Element session: it is the account's first device
   and can verify others.
3. Put the password and the recovery key in the environment (or the `env_file`) under the names
   the config gives (`password_secret`, `recovery_key_secret`). In a shell profile quote both
   in single quotes:

   ```sh
   export MATRIX_AGENT_PASSWORD='pa$$word'          # double quotes would expand $$ and $w
   export MATRIX_AGENT_RECOVERY_KEY='EsTx xxxx ...' # the spaces are part of the key
   ```

   A password with `$` in double quotes is expanded by the shell and arrives wrong (the login
   fails with `M_FORBIDDEN`); an unquoted recovery key is cut at its first space. A gateway run by launchd sees the launchd environment, not
   your shell's: after changing a secret, sync the environment to launchd again (or use the
   `env_file`) and restart the gateway.
4. Invite the account to rooms **by its MXID** (`@agent:matrix.org`), never by email. An
   email invite is a third-party invite that reaches the account only if that email is bound on
   an identity server; otherwise the account never sees it.

Log in by MXID: matrix.org's login (MAS) refuses email identifiers ("Unsupported login
identifier").

## Configuration

Install the extra (the key-holding packages first, pinned by hash):

```bash
pip install --no-deps --require-hashes -r deploy/matrix-requirements.txt
pip install -e ".[matrix]"
```

```yaml
adapters:
  matrix:
    accounts:
      - user_id: "@agent:matrix.org"       # log in by MXID
        consumer: agent                    # its sends go out as this account
        password_secret: MATRIX_SHMOBSTER_PASSWORD
        recovery_key_secret: MATRIX_SHMOBSTER_RECOVERY_KEY
        # homeserver: https://matrix-client.matrix.org    (default)
    groups: mention          # mention | names | all, as Signal's `groups`
    file_followup_s: 0       # as Signal's: a file-only message right behind the sender's addressed one
    accept_direct_invites: false
    max_text_bytes: 24000    # body + formatted_body share one 64 KiB event
conversations:
  team: {channel: matrix, key: "!roomid", consumers: [agent], admit: members, unaddressed_context: {}}
persons:
  ada: {matrix: ["@ada:matrix.org"]}
```

`key` is the room id (Element: Room settings > Advanced). Room ids are case-sensitive and, from
room version 12 on, have no `:server` part: never split one on `:`.

## Device, verification and key backup

- **One device, kept.** The first start logs in by password and keeps the access token and device
  id in `data_dir/matrix/<account>/session.json` (mode 0600), next to the crypto store. Later
  starts reuse them and never add a device. If the token is refused (the device was logged out
  in Element) the gateway logs in again with the same device id, so its keys and verification
  carry over. If the store itself is lost, the next start makes a new device: log the old one out
  in Element.
- **One owner per device.** Nothing else may run as the gateway's device: two processes on one
  crypto store corrupt it. A second gateway on the same account needs its own data_dir, and so
  its own device.
- **Verification.** With `recovery_key_secret` the device opens the account's secret storage,
  takes the self-signing key and signs itself, so Element shows it as verified and other clients
  keep sharing room keys with it. No emoji comparison is involved. The gateway never creates
  cross-signing keys or a backup: that would reset the trust set up in Element.
- **Key backup.** With the recovery key the device restores the account's server-side backup
  (`m.megolm_backup.v1.curve25519-aes-sha2`) at start, and again for a room when a message there
  will not decrypt, so history from before the device existed reads. It backs up the room keys
  of its own sends after each send and sync, so a reinstall reads them too.
- **Store lost** (a reinstall, a wiped data_dir): the next start logs in and makes a new device,
  signs it and restores the backup, so history still reads. Log the old device out in Element
  (the account's Sessions) so nothing else can use it.
- **Recovery key reset in Element** (a new key, or recovery set up again): put the new key in the
  secret and restart. The device signs itself again with the new self-signing key if the identity
  was reset; until then Element shows it unverified.
- **Never let a library bootstrap cross-signing for the account.** A new master key resets the
  trust every person set up for this account; Matrix libraries that offer "ensure cross-signing"
  for bots do exactly that.
- **Without a recovery key** the device works but is unverified: Element warns about it, clients
  may withhold room keys from it, and it reads only what arrives after it was made.
- **Encrypted rooms only.** The gateway sends nothing, files included, into a room that is not
  end-to-end encrypted: the send fails for good ("the room is not end-to-end encrypted"). Direct
  chats it opens itself are created encrypted. A listed room without encryption reports open
  with the reason "the room is not end-to-end encrypted" ([Closed rooms](#closed-rooms)); turn
  encryption on in Element (Security & Privacy > Encrypted), which cannot be undone.
- **Trust of others' devices.** The gateway encrypts to every device in a room, verified or not
  (trust on first use), as Signal does.

## Rooms

- **Invite the account by MXID**, never by email (see [Accounts](#accounts)).
- **Listed rooms** (under `conversations`) are group conversations. Listing a room is what joins
  it: its invite is accepted, and a pending invite is accepted at the next start. Every other
  invite is ignored and stays pending; a room the account already sits in but that is not listed
  produces nothing.
- **Spaces** only group rooms. Joining a space joins none of its rooms; list and invite each room.
  A room created inside a space defaults to "space members can join", which is open (the room is
  refused, see [Closed rooms](#closed-rooms)): set it to invite only. To put an existing room in a
  space: the space's "Manage & explore rooms", then Add > "Add existing room".
- **Direct chats.** A room that is not listed and has at most two members (or is in the account's
  `m.direct`) is a direct conversation, keyed by the other person as on Signal. Direct-chat
  invites are ignored unless `accept_direct_invites: true`, and then accepted only from senders
  the policy lets through. An agent that sends to a person with no direct chat yet opens one
  (encrypted, invite-only) and records it in `m.direct`. Typing and history open none.
- **Several accounts in one room** make one conversation. Each account syncs; an event is handled
  once, by event id. A message goes to the consumer whose account it mentions (pill or
  `m.mentions`), or whose account sent the message it replies to; else to the conversation's
  default, as on Signal. A direct message goes to the owner of the account it was sent to.
- **Our own accounts' posts** are not delivered as messages to the other agents: they were sent
  through the gateway.

## Closed rooms

`GET /v1/conversations/{label}/members` reads the room's state. Members are the joined users;
`admin` is a power level at or above what it takes to change the join rules or the power levels
(`events`, else `state_default`), not a fixed 100. In room version 12 the room's creators (the
`m.room.create` sender and `additional_creators`) outrank every power level.

The room is **open** when any of these holds; each reason is reported in words:

- the join rule is not `invite` (`public`, `knock`, `restricted`, `knock_restricted`);
- members other than admins can invite (the `invite` level is below the admin level);
- history is `world_readable`;
- guests can join (`guest_access: can_join`) and the join rule is not `invite`. Under `invite` a
  guest needs an invite like anyone else, and Element sets `can_join` on private rooms by
  default, so it adds nothing there;
- the room is not end-to-end encrypted. The gateway sends only into encrypted rooms (see
  [Encrypted rooms only](#device-verification-and-key-backup)), so an agent's reply would be
  refused; reporting the room open lets `admit: members` refuse it before a turn runs.

To close a room in Element, open its settings: click the room name in the room header and
choose **Settings** (or right-click the room in the room list > Settings). Then:

1. **Security & Privacy**: Access "Private (invite only)".
2. **Roles & Permissions**: in the permissions list, "Invite users" to Admin. Element's default lets any member invite, so a new room is
open until that is changed. Admins are who Element lists as Admin (power 100 by default), the room
creator in room version 12, and anyone else at the level that can change the join rules or power
levels. A state read that fails says nothing: the room counts as not
closed, `admit: members` admits no one by membership, and `unaddressed_context` holds nothing,
exactly as for a Signal group.

`admit: members` and `unaddressed_context` apply to Matrix rooms as they do to Signal groups
([README](../../README.md#several-agents-on-one-account)). Slack keeps neither, since a Slack
channel's openness cannot be read.

## Messages

- **Envelope.** `channel: matrix`; `sender: {id: "@user:server", kind: "human", number: null,
  name}` (the room display name); `platform_id` is the event id. Each `message.received` also
  carries `event_id` and `permalink`, a `https://matrix.to/#/<room>/<event>?via=<server>` link
  that opens the message in any client.
- **Text and formatting.** Inbound HTML (`formatted_body`) is read back into the text part's
  `styles` (BOLD, ITALIC, STRIKETHROUGH, MONOSPACE, SPOILER) and `mentions`, offsets in UTF-16
  code units, as on Signal. Outbound, the gateway renders those ranges into `formatted_body`; text
  is otherwise final (no Markdown). Over `max_text_bytes` is `422 too_long`.
- **Mentions** are Signal-shaped both ways: one U+FFFC in the text and `mentions: [{id, start,
  length: 1}]` with the MXID. Outbound, the gateway writes the display name into `body`, a pill
  into `formatted_body` and the id into `m.mentions.user_ids`.
- **Addressed**: a direct message, a mention of one of the gateway's accounts, a reply to one of
  their messages, or (`groups: names`) a serving agent's name; `groups: all` takes every message.
- **What counts as a mention.** Element makes a real mention (a pill, plus `m.mentions`) only when
  the name is picked from the autocomplete list; typing `@agent` and sending it gives plain
  text. Both count: a pill or `m.mentions` naming the account, or in the text, as a whole word and
  in any case, `@localpart` (`@agent`), the full id (`@agent:matrix.org`) or `@` and the
  account's current display name in that room (`@Cosima`). Always with the `@`: a bare name
  ("agent is broken") does not address the account, as on Signal; `groups: names` opts into
  bare names, through the consumer's `names` keywords. `@agent:other.org` is someone else.
- **Threads.** A message in a thread carries `thread` (the root's event id). A reply sent with
  `reply_to` a message in a thread goes into that thread, quoting it; `reply_to` a message outside
  threads is a quote-reply in the main timeline.
- **Edits** (`m.replace`) arrive as `message.edited` with the new parts and mentions; outbound
  edits replace by event id. **Deletes** are redactions. **Reactions** are `m.reaction`
  annotations; removing one is a redaction of the reaction event.
- **Files.** Images, files, audio and video are downloaded and, in encrypted rooms, decrypted;
  `GET /v1/attachments/{id}` serves the plaintext. A caption (Matrix 1.10: `body` beside
  `filename`) is the part's `caption`. Outbound files are encrypted in encrypted rooms.
- **History** comes from the server, decrypted with the device's keys, in the same shape as
  Slack's. With `thread`, the root and the thread's messages among the last 300 room events.

## Operations

- **Logs.** Each delivered message is logged with its account, room label, sender, event id and
  permalink, so an operator can open it from the log line.
- **Restart.** The sync token is stored, so a restart delivers only what is new. The first sync
  after a start asks for full state: the library keeps the token and the keys on disk but no
  room state, so an incremental sync from the stored token would leave it with no rooms, no
  members and no power levels (no openness, no display names, no direct-chat detection). With
  `full_state` the first sync returns every joined room's state and, in its timeline, only what
  arrived since the token. On the very first start ever (no token) the room's recent past is
  skipped rather than delivered.
- **Homeserver down, hung or throttling.** Outbound messages wait in the outbox and go out when
  the homeserver is back. History, typing and members answer 503 `unavailable` after 8 seconds,
  with the reason in the log. A profile picture is reported as `failed` within about a minute.
- **Channel status.** `up` in `/v1/channels` and `/v1/health` is true while every account syncs. It
  turns false at once when a sync fails with an error, and within 2 minutes when the homeserver is
  down, hung or throttling, plus up to a minute for each attachment that it was reading just then.
  `channel.down` names the account that failed first. It turns true again once every account has
  synced. After a long outage that can take about 5 minutes, the longest wait between two tries.
- **"could not decrypt"** in the log (a WARNING with the event id, room, sender, sender's device
  and megolm session): the device lacks that room key. The gateway then:
  1. asks for the key (`m.room_key_request` to the sender's devices and the account's own);
  2. holds the event, up to 500 per account for 24 hours, in `undecrypted.json` beside the
     crypto store, so a restart keeps it (the sync token has already moved past it);
  3. after every sync, tries the held events again (a forwarded key arrives as a to-device
     message), and every 10 minutes looks in the key backup for their rooms again;
  4. delivers an event the moment it decrypts, as an ordinary `message.received` (or edit,
     reaction, ...) with its original time, and logs "decrypted ... late". No other event type
     exists for it: a consumer sees nothing until then.

  After 24 hours it logs "gave up on ..." and drops the event. If
  it keeps happening: check the device is verified (Element: the account's sessions), and that
  the sender's client backs up keys and shares them with verified devices.
- **"recovery key not usable"**: wrong key, or recovery was reset in Element (a new key). Replace
  the secret and restart.
- **Re-authentication.** A refused token re-logs in on the same device. A changed password needs
  the new secret and a restart.

## Library

The adapter uses [mindroom-nio](https://github.com/mindroom-ai/mindroom-nio) 1.4.8, a fork of
matrix-nio, pinned exactly and by hash (`deploy/matrix-requirements.txt`). Why not the others,
checked at the source in December 2026:

- **matrix-nio 0.26.0** (upstream) moved to vodozemac, but its sync schema rejects room version 12
  ids (`RoomRegex "^!.+:.+$"`; the fix, matrix-nio#546, is unmerged), and SAS verification against
  Element regressed (#567, #570).
- **mautrix-python** needs python-olm, i.e. libolm, which is deprecated and ships no macOS wheels.
- **matrix-rust-sdk** has no Python binding on PyPI.

Prior art, found after this was mostly built and compared afterwards
([comparison on #35](https://github.com/voitta-ai/voitta-gateway/issues/35#issuecomment-7596136871)):

- **nanobot** ([HKUDS/nanobot](https://github.com/HKUDS/nanobot), MIT, its Matrix channel):
  matrix-nio; handles interactive SAS verification, encrypted attachments, `m.thread` and
  `m.mentions`, with no key-backup restore. The reference for human-started emoji verification.
- **Hermes Agent** ([NousResearch/hermes-agent](https://github.com/NousResearch/hermes-agent),
  MIT, its Matrix gateway): mautrix, whose `OlmMachine.verify_with_recovery_key` takes the same
  recovery key > secret storage > self-sign path as `matrix_keys`. Not adopted: it needs
  python-olm (libolm) and a Postgres crypto store.
- **loopzero-gateways**: TypeScript; not a fit for a Python gateway.

The fork has the v12 fix and vodozemac, and is released often. Its risk: one organisation
maintains it, and it holds the account's keys. Neither nio line supports key backup or
cross-signing with an existing identity, so `voitta_gateway/adapters/matrix_keys.py` does both
from the spec (secret storage, self-signing, backup v1). Going back to upstream matrix-nio once
#546 is released means changing the extra and re-checking room v12 sync; the adapter uses only
APIs both share.

## Limits

- No calls.
- **Direct chats that grow.** A room is a direct chat only while it holds the account and one
  other person (joined or invited), whatever `m.direct` says. Once a third person is in it, it
  is an unlisted group: nothing from it is delivered, and replies to the earlier peer open a new
  direct chat.
- **Inbound files.** A file is downloaded only when its event declares a size, up to 100 MB. The
  download streams and stops as soon as it passes the declared size or the cap. A file with no
  declared size, a larger one, or one that runs past its size is not stored: the gateway logs a
  WARNING, and the message is still delivered with the file part marked `missing`.
- **Outbound files.** `max_attachment_mb` in `/v1/channels` is the homeserver's upload limit
  (`m.upload.size` from `/_matrix/client/v1/media/config`), read at start and after every
  reconnect; the smallest across accounts. 100 when the server states none. matrix.org states
  1024.
- A send with text and files goes out as one Matrix event per part. If a later part fails, the
  outbox retries the whole send, and the parts that already went out appear twice.
- Removing a reaction works for reactions the gateway made since it started.
- No read receipts or presence.
- Room upgrades (tombstones) are not followed: list the new room id.
