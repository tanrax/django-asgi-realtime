"""
Event-style websocket views: connect, receive and disconnect hooks.

``WebSocketConsumer`` is to a websocket view what Django's class-based views
are to function views: a thin layer on top. It inherits everything from the
function view it compiles to (middleware, sessions, Origin checks, limits,
backpressure and cancellation).
"""

import json
from typing import Any, ClassVar, Self

from django.http import HttpRequest

from .decorators import WebSocketEndpoint, websocket
from .pubsub import Message, SubscriptionOverflow, pubsubs
from .websocket import CloseCode, WebSocket, WebSocketState


class WebSocketConsumer:
	"""
	Subclass and override the hooks; mount it with ``as_view()``::

	    class Chat(WebSocketConsumer):
	        decode_json = True

	        async def receive(self, message): ...

	    urlpatterns = [path("ws/chat/<slug:room>/", Chat.as_view())]

	With ``decode_json = True`` text frames are parsed before ``receive()``.
	Invalid JSON closes the connection with 1007 and binary frames with 1003.
	``limits`` takes the same overrides as ``@websocket(...)``.
	"""

	decode_json: ClassVar[bool] = False
	limits: ClassVar[dict[str, Any]] = {}

	def __init__(
		self, request: HttpRequest, websocket: WebSocket, **kwargs: Any
	) -> None:
		self.request = request
		self.websocket = websocket
		self.kwargs = kwargs

	@classmethod
	def as_view(cls) -> WebSocketEndpoint:
		async def view(
			request: HttpRequest, websocket: WebSocket, **kwargs: Any
		) -> None:
			consumer: Self = cls(request, websocket, **kwargs)
			await consumer.dispatch()

		view.__name__ = view.__qualname__ = cls.__name__
		view.__module__ = cls.__module__
		return websocket(**cls.limits)(view)

	async def dispatch(self) -> None:
		await self.connect()
		if self.websocket.state is not WebSocketState.CONNECTED:
			return  # connect() rejected the handshake
		try:
			async for frame in self.websocket:
				if not self.decode_json:
					await self.receive(frame)
					continue
				if not isinstance(frame, str):
					await self.websocket.close(
						CloseCode.UNSUPPORTED_DATA, "Expected a JSON text frame"
					)
					break
				try:
					message = json.loads(frame)
				except json.JSONDecodeError:
					await self.websocket.close(
						CloseCode.INVALID_PAYLOAD, "Invalid JSON"
					)
					break
				await self.receive(message)
		finally:
			# Also runs if the connection cancels the view (server shutdown, or
			# the client left while receive() was busy).
			await self.disconnect(self.websocket.close_code or CloseCode.GOING_AWAY)

	# Hooks.

	async def connect(self) -> None:
		"""Accept, or close() to reject the handshake."""
		await self.websocket.accept()

	async def receive(self, message: Any) -> None:
		"""One incoming frame: str/bytes, or the decoded JSON value."""

	async def disconnect(self, code: int) -> None:
		"""The connection ended with ``code``. Release resources here."""

	async def on_message(self, message: Message) -> None:
		"""A message arrived on a topic passed to listen(). Default: forward it."""
		await self.websocket.send_text(message.json)

	# Pub/sub.

	async def listen(self, topic: str, *, using: str = "default") -> None:
		"""
		Call ``on_message()`` for every message published to ``topic`` (with
		``apublish``/``publish``, from any process) until the connection ends.

		This is Channels' ``group_add`` plus ``group_send`` handlers. When it
		returns the subscription is active: nothing published afterwards is
		missed. A subscriber that falls behind is closed with 1013.
		"""
		subscription = pubsubs[using].subscribe(topic)
		await subscription.__aenter__()

		async def forward() -> None:
			try:
				async for message in subscription:
					await self.on_message(message)
			except SubscriptionOverflow:
				await self.websocket.close(
					CloseCode.TRY_AGAIN_LATER, "Subscriber too slow"
				)
			finally:
				await subscription.__aexit__(None, None, None)

		self.websocket.spawn(forward())
