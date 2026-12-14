from typing import Any

import django

from .handler import RealtimeASGIHandler


def get_asgi_application(*, websocket_fallback: Any = None) -> RealtimeASGIHandler:
	"""
	Drop-in replacement for ``django.core.asgi.get_asgi_application()``.

	Pass ``websocket_fallback`` (an ASGI application, such as a Channels
	``URLRouter``) to send websocket URLs without a websocket view there.
	"""
	django.setup(set_prefix=False)
	return RealtimeASGIHandler(websocket_fallback=websocket_fallback)
