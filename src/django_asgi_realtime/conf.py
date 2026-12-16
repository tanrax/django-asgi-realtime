"""Access to the ``REALTIME`` setting, with defaults."""

from typing import Any

from django.conf import settings

DEFAULTS: dict[str, Any] = {
	# Validate the Origin header against ALLOWED_HOSTS and CSRF_TRUSTED_ORIGINS.
	"CHECK_ORIGIN": True,
	# Non-browser clients do not send Origin; browsers always do.
	"ALLOW_MISSING_ORIGIN": True,
	# Largest text (UTF-8) or binary frame accepted, in bytes. Larger: 1009.
	"MAX_MESSAGE_SIZE": 1024 * 1024,
	# Data frames per second a client may send on average. Faster: 1008. None
	# disables the limit.
	"MESSAGE_RATE": None,
	# Frames a client may send in a burst above MESSAGE_RATE. None: one
	# second's worth (MESSAGE_RATE, at least 1).
	"MESSAGE_BURST": None,
	# Frames read from the client but not yet consumed by the view.
	"INBOX_SIZE": 32,
	# How long the inbox may stay full, or a send may wait for a slow client,
	# before closing with 1013.
	"BACKPRESSURE_TIMEOUT": 10.0,
	# Seconds between heartbeat ticks. None disables the heartbeat task.
	"HEARTBEAT_INTERVAL": 20.0,
	# Close with 1001 if nothing arrives from the client for this long. None
	# disables it: protocol-level pongs are invisible to ASGI applications, so
	# only enable it together with an application-level ping/pong.
	"HEARTBEAT_TIMEOUT": None,
	# Text frame sent on every heartbeat tick (application-level ping).
	"HEARTBEAT_PAYLOAD": None,
	# After a disconnect, how long a view that is not reading may keep running.
	"DISCONNECT_GRACE": 1.0,
	# Middleware around websockets. None: settings.MIDDLEWARE. All of it must
	# be async-capable, or the handler refuses to start.
	"MIDDLEWARE": None,
	# Threads shared by all websocket connections for their sync code (ORM,
	# sync middleware). Also bounds the database connections they open.
	"THREAD_POOL_SIZE": 8,
	# Before running sync code, each of those threads runs Django's
	# close_old_connections() if this many seconds passed since its last check
	# (and always after a database error): CONN_MAX_AGE and CONN_HEALTH_CHECKS
	# then work as in HTTP requests. None disables it.
	"DATABASE_CHECK_INTERVAL": 60.0,
	# Multiplexed endpoint: topics one connection may subscribe to at once.
	"MAX_SUBSCRIPTIONS": 100,
	# Multiplexed endpoint: most messages replayed when a client recovers.
	"HISTORY_LIMIT": 100,
	# Presence: seconds between state broadcasts; nodes silent for three
	# intervals are considered gone.
	"PRESENCE_INTERVAL": 5.0,
	# Lifespan shutdown: how long to wait for connections to close.
	"SHUTDOWN_TIMEOUT": 10.0,
}


def realtime_setting(name: str) -> Any:
	user_settings: dict[str, Any] = getattr(settings, "REALTIME", {})
	return user_settings.get(name, DEFAULTS[name])
