"""ASGI handler that serves Django's HTTP and WebSocket connections."""

import contextlib
import io
import logging
from collections import ChainMap
from collections.abc import Iterator
from typing import Any

from asgiref.sync import sync_to_async
from django.conf import settings
from django.core import signals
from django.core.exceptions import ImproperlyConfigured, PermissionDenied
from django.core.handlers.asgi import ASGIHandler, ASGIRequest, get_script_prefix
from django.core.handlers.base import BaseHandler
from django.http import Http404, HttpRequest, HttpResponse, HttpResponseBase
from django.urls import Resolver404, get_resolver, get_urlconf, set_script_prefix
from django.utils.module_loading import import_string

from .conf import realtime_setting
from .connection import Connection, Limits, shutdown_connections
from .decorators import get_websocket_limits, get_websocket_view
from .origin import is_origin_allowed
from .presence import presence_trackers
from .pubsub import pubsubs
from .threads import ExecutorPool
from .websocket import (
	CloseCode,
	Message,
	Receive,
	Send,
	WebSocket,
	WebSocketDisconnect,
	WebSocketState,
)

logger = logging.getLogger("django_asgi_realtime")


class WebSocketRequest(ASGIRequest):
	"""
	The HttpRequest of the opening handshake.

	A WebSocket handshake is an HTTP GET, so we reuse ASGIRequest and let
	everything that reads headers, cookies or the path keep working.
	"""

	websocket: WebSocket
	websocket_connection: Connection

	def __init__(self, scope: Message) -> None:
		# A ChainMap instead of a copy of the scope: one dict less per connection.
		super().__init__(ChainMap({"method": "GET"}, scope), io.BytesIO())  # type: ignore[arg-type]

	def _get_scheme(self) -> str:
		# ws/wss map to http/https so is_secure() and build_absolute_uri() work.
		return "https" if self.scope.get("scheme") == "wss" else "http"


class ConnectionFinished(HttpResponse):
	"""
	What the innermost "view" returns once the websocket view is done.

	Middleware sees a regular response whose lifetime spans the whole
	connection, so SessionMiddleware saves the session at disconnect.
	"""

	status_code = 101


def check_async_capable(middleware: list[str]) -> None:
	"""
	Refuse synchronous-only middleware around websockets.

	Django adapts such middleware by running it in a thread and calling the
	rest of the chain with async_to_sync, so the thread stays busy for the
	whole connection. With a bounded pool of threads, connections would queue
	behind each other; with one thread per connection, memory would explode.
	"""
	sync_only = [
		path
		for path in middleware
		if not getattr(import_string(path), "async_capable", False)
	]
	if sync_only:
		raise ImproperlyConfigured(
			"These middleware are synchronous only: "
			+ ", ".join(sync_only)
			+ ". Around a websocket each would hold a thread for the whole "
			"connection. Make them async-capable (MiddlewareMixin, or "
			"django.utils.decorators.sync_and_async_middleware), or leave them "
			"out of websockets with REALTIME['MIDDLEWARE']."
		)


@contextlib.contextmanager
def middleware_setting(middleware: list[str]) -> Iterator[None]:
	"""
	Make BaseHandler.load_middleware() read ``middleware``.

	It only reads settings.MIDDLEWARE; this runs once, when the handler is
	created at startup.
	"""
	original = settings.MIDDLEWARE
	settings.MIDDLEWARE = middleware
	try:
		yield
	finally:
		settings.MIDDLEWARE = original


class WebSocketHandler(BaseHandler):
	"""
	Run settings.MIDDLEWARE (or REALTIME["MIDDLEWARE"]) around a websocket view.

	The chain is the same one HTTP uses: process_request and the request half
	of __acall__ happen during the handshake, the websocket view runs as the
	innermost handler, and process_response runs after the connection ends.
	"""

	def __init__(self) -> None:
		super().__init__()
		middleware = realtime_setting("MIDDLEWARE")
		chain = list(settings.MIDDLEWARE if middleware is None else middleware)
		check_async_capable(chain)
		with middleware_setting(chain):
			self.load_middleware(is_async=True)

	async def _get_response_async(self, request: HttpRequest) -> HttpResponseBase:
		callback, callback_args, callback_kwargs = self.resolve_request(request)
		view = get_websocket_view(callback)
		if view is None:
			raise Http404("No websocket view is mounted at this URL.")
		if not is_origin_allowed(request):
			raise PermissionDenied("Origin not allowed.")
		connection: Connection = request.websocket_connection  # type: ignore[attr-defined]
		if limits := get_websocket_limits(callback):
			connection.configure(**limits)
		for middleware_method in self._view_middleware:
			response = await middleware_method(
				request, callback, callback_args, callback_kwargs
			)
			if response:
				return response
		with contextlib.suppress(WebSocketDisconnect):
			await connection.run_view(
				view(request, connection.websocket, *callback_args, **callback_kwargs)
			)
		return ConnectionFinished()


class RealtimeASGIHandler(ASGIHandler):
	"""Django's ASGIHandler plus the ``websocket`` and ``lifespan`` scopes."""

	websocket_request_class = WebSocketRequest

	def __init__(self, *, websocket_fallback: Any = None) -> None:
		"""
		``websocket_fallback`` is an ASGI application (typically a Channels
		router) that receives the websocket connections for which urls.py
		has no websocket view. It lets both live in one project while
		migrating one route at a time.
		"""
		super().__init__()
		self.websocket_handler = WebSocketHandler()
		self.websocket_fallback = websocket_fallback
		self.sync_executors = ExecutorPool(
			realtime_setting("THREAD_POOL_SIZE"),
			realtime_setting("DATABASE_CHECK_INTERVAL"),
		)

	async def __call__(self, scope: Message, receive: Receive, send: Send) -> None:
		if scope["type"] == "websocket":
			if self.websocket_fallback is not None and not self.has_websocket_view(
				scope
			):
				await self.websocket_fallback(scope, receive, send)
				return
			async with self.sync_executors.context():
				await self.handle_websocket(scope, receive, send)
			return
		if scope["type"] == "lifespan":
			await self.handle_lifespan(receive, send)
			return
		await super().__call__(scope, receive, send)

	def has_websocket_view(self, scope: Message) -> bool:
		path_info = self.websocket_request_class(scope).path_info
		try:
			match = get_resolver(get_urlconf()).resolve(path_info)
		except Resolver404:
			return False
		return get_websocket_view(match.func) is not None

	async def handle_websocket(
		self, scope: Message, receive: Receive, send: Send
	) -> None:
		set_script_prefix(get_script_prefix(scope))
		await signals.request_started.asend(sender=self.__class__, scope=scope)
		connection = Connection(scope, receive, send, Limits.from_settings())
		request = self.websocket_request_class(scope)
		request.websocket = connection.websocket
		request.websocket_connection = connection
		connection.request = request

		async def serve() -> HttpResponseBase:
			response = await self.websocket_handler.get_response_async(request)
			with contextlib.suppress(WebSocketDisconnect):
				await self.finish_websocket(connection.websocket, response)
			return response

		response = await connection.run(serve())
		# Sends request_finished, which closes this connection's DB connections.
		await sync_to_async(response.close)()

	async def finish_websocket(
		self, websocket: WebSocket, response: HttpResponseBase
	) -> None:
		if websocket.state is WebSocketState.CONNECTING:
			# Middleware or the view refused the connection before accepting it:
			# forward Django's response (404, 403, a login redirect...).
			body = b"" if response.streaming else response.content  # type: ignore[attr-defined]
			headers = [
				(name.lower().encode("latin1"), value.encode("latin1"))
				for name, value in response.items()
			]
			await websocket.reject(response.status_code, headers, body)
		elif websocket.state is WebSocketState.CONNECTED:
			if response.status_code >= 500:
				await websocket.close(CloseCode.INTERNAL_ERROR)
			else:
				await websocket.close()

	async def handle_lifespan(self, receive: Receive, send: Send) -> None:
		"""Close websockets politely (1001 Going Away) when the server stops."""
		while True:
			message = await receive()
			if message["type"] == "lifespan.startup":
				await send({"type": "lifespan.startup.complete"})
			elif message["type"] == "lifespan.shutdown":
				await self.shutdown()
				await send({"type": "lifespan.shutdown.complete"})
				return

	async def shutdown(self) -> None:
		await shutdown_connections(
			CloseCode.GOING_AWAY, realtime_setting("SHUTDOWN_TIMEOUT")
		)
		await presence_trackers.aclose_all()
		await pubsubs.aclose_all()
		self.sync_executors.shutdown()
