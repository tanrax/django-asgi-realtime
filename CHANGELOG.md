# Changelog

All notable changes to django-asgi-realtime are documented here. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses [Semantic Versioning](https://semver.org/).

## 1.2.0 (2026-12-16)

### Added

- Recovery now says whether it is complete. The reply to a `subscribe` with `since` is `{"recovered": N, "complete": true}`, or `{"recovered": 0, "complete": false}` when some missed messages can no longer be replayed. On a topic without history it is `{"recovered": null, "complete": false}`.
- `realtime.js`: an `onGap(reply)` handler, called when missed messages could not be replayed (reload the state there), and a `since` option for the first subscription.
- `alast_id(topic)` and `last_id(topic)` in `django_asgi_realtime.pubsub`: the id to pass as `since` from a rendered page, so messages published between rendering and subscribing are not lost. `None` when the backend keeps no history.
- `BasePubSub.arecover(topic, since, limit)`, which returns a `Recovery(messages, complete)`, and `BasePubSub.alast_id(topic)`. Backends implement `_last_id()` and `_history_intact()`.
- `InvalidMessageId`, raised by `ahistory()` and `arecover()` for an id the backend could never have produced.

### Fixed

- Recovery could lose messages without telling anyone. With more than `HISTORY_LIMIT` missed messages, the client got the oldest ones and then the live ones, with a gap in between and a reply that looked complete; when retention (`RETENTION`, `HISTORY_SIZE`, `HISTORY_TTL`) had already deleted some, the gap was silent too. Now nothing is replayed and the reply says `complete: false`.
- A malformed `since` made the multiplexed endpoint log an exception and answer `internal error`. It now answers `invalid since`.

### Changed

- `RETENTION` in `SQLitePubSub`, `DatabasePubSub` and `PostgresPubSub` never deletes the newest message: recovery needs it to tell whether anything after `since` was deleted.

## 1.1.1 (2026-12-16)

### Changed

- Releases are published by GitHub Actions when a `vX.Y.Z` tag is pushed: the tests run against Redis and PostgreSQL, the package goes to PyPI with Trusted Publishing and the release appears on GitHub with its notes from this file.
- README: a Contributing section and how to release a new version.

## 1.1.0 (2026-12-16)

### Added

- `PresenceTracker.count(topic)`: how many users (presence keys) are present across every process, however many connections each one has.
- Rate limiting per connection with the `MESSAGE_RATE` and `MESSAGE_BURST` settings (a token bucket). A client that sends data frames faster is closed with 1008. Disabled by default.
- Limits per view: `@websocket(...)` accepts any limit in lowercase (`max_message_size`, `message_rate`, `message_burst`, `inbox_size`, `backpressure_timeout`, `heartbeat_interval`, `heartbeat_timeout`, `heartbeat_payload`, `disconnect_grace`) and overrides the `REALTIME` settings for that view's connections. Unknown names raise `TypeError`.
- `WebSocketConsumer.limits`, a dictionary with the same overrides for consumers.
- A heartbeat timeout can now be enabled only where the client pings, for example on the multiplexed endpoint: `websocket(heartbeat_timeout=60)(endpoint.websocket_view)`.
- Signals in `django_asgi_realtime.signals`: `websocket_connected`, `websocket_disconnected` (with `code` and `duration`), `websocket_limit_exceeded` (with `limit` and `code`) and `subscription_overflowed`. They are sent with `asend_robust()`, so a failing receiver never breaks a connection, and none is sent per message.
- Process-wide counters in `django_asgi_realtime.stats`, read with `get_stats()`: open, opened and closed connections, messages received and sent, closes caused by each limit and subscription overflows.
- `CloseCode.ABNORMAL_CLOSURE` (1006), reported by `websocket_disconnected` when a client vanishes without a close frame.
- README: close codes sent by the server, limits per view, the `Monitoring` and `Database connections` sections and new notes for projects migrating from Channels.

### Fixed

- Database connections held by long-lived WebSockets are now checked while the WebSocket is open, not only when it opens and closes. Before, a connection closed by the database server (an idle timeout, a failover, a restart) made every query of the WebSockets sharing that thread fail until one of them ended, even with `CONN_HEALTH_CHECKS`. Now each thread of `THREAD_POOL_SIZE` runs Django's `close_old_connections()` before running code, at most every `DATABASE_CHECK_INTERVAL` seconds (new setting, 60 by default, `None` disables it) and always after a database error. `CONN_MAX_AGE` and `CONN_HEALTH_CHECKS` now work as they do in HTTP requests.
- On ASGI lifespan shutdown, the threads of `THREAD_POOL_SIZE` close their database connections before exiting.

### Changed

- `Limits` has two new fields, `message_rate` and `message_burst`, both optional, so code that builds `Limits` directly keeps working.
- The heartbeat reads its limits on every tick, so a view can enable, change or disable it after the connection has started. An idle connection still runs only its reader task when no heartbeat is configured.

## 1.0.0 (2026-12-14)

First stable release.
