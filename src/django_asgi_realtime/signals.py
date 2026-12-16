"""
Signals for monitoring websocket connections.

Each is sent with ``asend_robust()``: a receiver that raises is logged by
Django and never breaks the connection. Sync receivers run in the
connection's thread pool, so prefer async receivers. None of them is sent
per message; count messages with ``django_asgi_realtime.stats``.

- ``websocket_connected(sender, websocket, request)``: after ``accept()``.
- ``websocket_disconnected(sender, websocket, request, code, duration)``:
  when an accepted connection ends. ``code`` is the close code (1006 when the
  client vanished without one) and ``duration`` the seconds since accept.
- ``websocket_limit_exceeded(sender, websocket, request, limit, code)``: the
  server closed the connection because of ``limit``, one of
  ``"message_size"``, ``"message_rate"``, ``"inbox"``, ``"send"`` or
  ``"heartbeat"``.
- ``subscription_overflowed(sender, backend, topic)``: a pub/sub subscriber
  fell behind and lost messages. ``sender`` is the backend class.
"""

from django.dispatch import Signal

websocket_connected = Signal()
websocket_disconnected = Signal()
websocket_limit_exceeded = Signal()
subscription_overflowed = Signal()
