# Signal

Signal setup and behaviour for voitta-gateway: the account, voice calls, what a Signal message
carries and what history means. The overview, the shared-account routing and the consumer
contract are in the [README](../../README.md).

## Account and daemon

The gateway talks to a signal-cli JSON-RPC daemon (`adapters.signal`): it starts one itself
(`spawn: true`) or connects to one on `tcp`. A Signal account admits exactly one process at a
time, so nothing else may run signal-cli on that account. Groups are closed unless listed under
`conversations` ([README](../../README.md), "Several agents on one account").

## Voice calls

Signal voice calls need
signal-call-tunnel, which only the `with-signal-calls` build target includes; it is experimental.
The tunnel is built against RingRTC >= 2.72 with the patches in `deploy/tunnel/` (see the
Dockerfile header).

## Messages

- **Signal messages** carry `timestamp` (the sender's sent timestamp, Signal's id for the message) and `mentions: [{id, start, length,
  self}]` exactly as signal-cli reports them: UTF-16 offsets, one U+FFFC per mention in the text.
  To mention someone, put one U+FFFC in the text and add `mentions: [{id, start, length: 1}]` to
  the text part, with the person's `sender.id` and the U+FFFC's UTF-16 offset; anything else is
  `422 bad_mentions`, because an off-by-one mention tags the wrong person. The label shift applies.
  React, edit or delete by `message_id`; the gateway keeps the platform ids.
- **Signal history** is the gateway's own record (Signal has no history API): the messages it
  delivered as events and the ones it sent, kept current through edits and deletes, from the time
  it started recording. Group chatter that did not address the agent is not kept (see
  `unaddressed_context` in the [README](../../README.md#several-agents-on-one-account) for the in-memory exception). Page back with
  `before=<oldest message_id>`; bound a day with `since=<ISO time>`. Each page is at most 200.
