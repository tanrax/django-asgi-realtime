"""Mark async functions as websocket views so they can live in urls.py."""

import dataclasses
import inspect
from collections.abc import Awaitable, Callable
from functools import wraps
from typing import Any, Protocol, overload

from django.http import HttpRequest, HttpResponse

from .connection import Limits
from .websocket import WebSocket

type WebSocketView = Callable[..., Awaitable[None]]


class WebSocketEndpoint(Protocol):
	"""What ``@websocket`` returns: an HTTP view that carries the real one."""

	websocket_view: WebSocketView
	websocket_limits: dict[str, Any]

	async def __call__(
		self, request: HttpRequest, *args: Any, **kwargs: Any
	) -> HttpResponse: ...


LIMIT_NAMES = frozenset(field.name for field in dataclasses.fields(Limits))


@overload
def websocket(view: WebSocketView, /) -> WebSocketEndpoint: ...


@overload
def websocket(
	view: None = None, /, **limits: Any
) -> Callable[[WebSocketView], WebSocketEndpoint]: ...


def websocket(
	view: WebSocketView | None = None, /, **limits: Any
) -> WebSocketEndpoint | Callable[[WebSocketView], WebSocketEndpoint]:
	"""
	Turn ``async def view(request, websocket, **kwargs)`` into something
	``path()`` accepts.

	The returned callable is a regular async HTTP view that answers
	``426 Upgrade Required``, so a plain GET to a websocket URL fails loudly.
	The websocket handler finds the original view in ``websocket_view``.

	With arguments, they override the ``REALTIME`` limits for this view,
	in lowercase: ``@websocket(heartbeat_timeout=60, message_rate=10)``.
	"""
	if unknown := set(limits) - LIMIT_NAMES:
		raise TypeError(f"Unknown websocket limits: {', '.join(sorted(unknown))}.")
	if view is None:
		return lambda view: make_endpoint(view, limits)
	return make_endpoint(view, limits)


def make_endpoint(view: WebSocketView, limits: dict[str, Any]) -> WebSocketEndpoint:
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
	http_view.websocket_limits = limits  # type: ignore[attr-defined]
	return http_view  # type: ignore[return-value]


def get_websocket_view(callback: Callable[..., Any]) -> WebSocketView | None:
	return getattr(callback, "websocket_view", None)


def get_websocket_limits(callback: Callable[..., Any]) -> dict[str, Any]:
	return getattr(callback, "websocket_limits", {})


__all__ = [
	"WebSocket",
	"WebSocketEndpoint",
	"get_websocket_limits",
	"get_websocket_view",
	"websocket",
]
