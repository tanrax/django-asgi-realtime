"""Mark async functions as websocket views so they can live in urls.py."""

import inspect
from collections.abc import Awaitable, Callable
from functools import wraps
from typing import Any, Protocol

from django.http import HttpRequest, HttpResponse

from .websocket import WebSocket

type WebSocketView = Callable[..., Awaitable[None]]


class WebSocketEndpoint(Protocol):
	"""What ``@websocket`` returns: an HTTP view that carries the real one."""

	websocket_view: WebSocketView

	async def __call__(
		self, request: HttpRequest, *args: Any, **kwargs: Any
	) -> HttpResponse: ...


def websocket[V: WebSocketView](view: V) -> WebSocketEndpoint:
	"""
	Turn ``async def view(request, websocket, **kwargs)`` into something
	``path()`` accepts.

	The returned callable is a regular async HTTP view that answers
	``426 Upgrade Required``, so a plain GET to a websocket URL fails loudly.
	The websocket handler finds the original view in ``websocket_view``.
	"""
	if not inspect.iscoroutinefunction(view):
		raise TypeError(f"{view.__qualname__} must be an async function.")

	@wraps(view)
	async def http_view(
		request: HttpRequest, *args: Any, **kwargs: Any
	) -> HttpResponse:
		response = HttpResponse(
			"This endpoint only accepts WebSocket connections.\n",
			status=426,
			content_type="text/plain",
		)
		response["Upgrade"] = "websocket"
		response["Connection"] = "Upgrade"
		return response

	http_view.websocket_view = view  # type: ignore[attr-defined]
	return http_view  # type: ignore[return-value]


def get_websocket_view(callback: Callable[..., Any]) -> WebSocketView | None:
	return getattr(callback, "websocket_view", None)


__all__ = ["WebSocket", "WebSocketEndpoint", "get_websocket_view", "websocket"]
