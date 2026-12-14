"""Old names used by the phase 1-4 tests; the client is now public API."""

from django_asgi_realtime.testing import WebSocketClosed as Closed
from django_asgi_realtime.testing import WebSocketRejected as Rejected
from django_asgi_realtime.testing import WebSocketTestSession as WebSocketSession

__all__ = ["Closed", "Rejected", "WebSocketSession"]
