# Slack

Slack setup and behaviour for voitta-gateway. The overview, the shared-account routing and the
consumer contract are in the [README](../../README.md).

## App and features

App: create it from [deploy/slack-app-manifest.yaml](../../deploy/slack-app-manifest.yaml) (a separate app from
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

