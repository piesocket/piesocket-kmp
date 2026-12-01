# Changelog

## v8.0.0 - Unreleased

First release. Kotlin Multiplatform client for Android, iOS and JVM, at feature
parity with piesocket-js 8.0:

- Protocol v4 (one socket for all channels) and v3.
- Presence with deltas, `refreshMembers()`, multiple tabs as separate members.
- Private channels: per-subscribe `jwt`, client `jwt`, or `authEndpoint`.
- Binary messages (raw on the first channel, wrapped on the others).
- `listen`, `addListener` (with removal), wildcard, lifecycle callbacks, Flows.
- Reconnect with backoff, re-subscribing every channel; stops on fatal server
  errors; `autoReconnect = false` to opt out.
- Unsubscribing the first channel moves the connection to the next one, with
  that channel's own token.
