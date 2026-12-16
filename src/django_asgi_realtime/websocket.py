"""The WebSocket object handed to websocket views."""

import asyncio
import contextlib
import enum
import json
from collections.abc import AsyncIterator, Awaitable, Callable, Coroutine, Iterable
from typing import Any

from django.core.serializers.json import DjangoJSONEncoder

type Message = dict[str, Any]
type Receive = Callable[[], Awaitable[Message]]
type Send = Callable[[Message], Awaitable[None]]
type Spawner = Callable[[Coroutine[Any, Any, Any]], asyncio.Task[Any]]
type AcceptHook = Callable[[], Awaitable[None]]


class WebSocketState(enum.Enum):
	CONNECTING = "connecting"
	CONNECTED = "connected"
	CLOSED = "closed"


class CloseCode(enum.IntEnum):
	"""Close codes from RFC 6455, section 7.4.1, that the framework uses."""

	NORMAL = 1000
	GOING_AWAY = 1001
	PROTOCOL_ERROR = 1002
	UNSUPPORTED_DATA = 1003
	# Never sent: it reports a connection lost without a close frame.
	ABNORMAL_CLOSURE = 1006
	INVALID_PAYLOAD = 1007
	POLICY_VIOLATION = 1008
	MESSAGE_TOO_BIG = 1009
	INTERNAL_ERROR = 1011
	SERVICE_RESTART = 1012
	TRY_AGAIN_LATER = 1013


class WebSocketDisconnect(Exception):
	"""The peer went away, or the connection was closed by the server."""

	def __init__(self, code: int = CloseCode.NORMAL, reason: str = "") -> None:
		super().__init__(code, reason)
		self.code = code
		self.reason = reason


class WebSocket:
	"""
	A thin, typed wrapper around the ASGI ``websocket`` protocol.

	It only knows about ASGI messages: routing, middleware and concurrency
	live in the handler, so this class stays easy to test and to reason about.
	"""

	def __init__(self, scope: Message, receive: Receive, send: Send) -> None:
		if scope["type"] != "websocket":
			raise ValueError(f"Expected a websocket scope, got {scope['type']!r}.")
		self.scope = scope
		self._receive = receive
		self._send = send
		self.state = WebSocketState.CONNECTING
		self.close_code: int | None = None
		self.close_reason = ""
		self.subprotocol: str | None = None
		self._connect_received = False
		# Set by the connection supervisor (phase 3) to run sibling tasks.
		self.spawner: Spawner | None = None
		# Set by the connection supervisor, awaited once accept() succeeds.
		self.on_accept: AcceptHook | None = None

	@property
	def subprotocols(self) -> list[str]:
		"""Subprotocols offered by the client, in order of preference."""
		return list(self.scope.get("subprotocols", []))

	@property
	def path(self) -> str:
		return self.scope["path"]

	def spawn(self, coro: Coroutine[Any, Any, Any]) -> asyncio.Task[Any]:
		"""
		Run ``coro`` next to the view, inside the connection's TaskGroup.

		The task is cancelled when the connection ends. If it raises, the
		connection is closed with 1011 instead of leaking a dangling task.
		"""
		if self.spawner is None:
			coro.close()
			raise RuntimeError("This WebSocket is not supervised by a Connection.")
		return self.spawner(coro)

	# Handshake.

	async def _wait_for_connect(self) -> None:
		if self._connect_received:
			return
		message = await self._receive()
		if message["type"] == "websocket.disconnect":
			self._mark_closed(message.get("code", CloseCode.NORMAL), "")
			raise WebSocketDisconnect(self.close_code or CloseCode.NORMAL)
		if message["type"] != "websocket.connect":
			raise RuntimeError(f"Expected websocket.connect, got {message['type']!r}.")
		self._connect_received = True

	async def accept(
		self,
		subprotocol: str | None = None,
		headers: Iterable[tuple[bytes, bytes]] = (),
	) -> None:
		if self.state is not WebSocketState.CONNECTING:
			raise RuntimeError("accept() can only be called once, before any data.")
		if subprotocol is not None and subprotocol not in self.subprotocols:
			raise ValueError(f"The client did not offer subprotocol {subprotocol!r}.")
		await self._wait_for_connect()
		message: Message = {"type": "websocket.accept", "subprotocol": subprotocol}
		if headers := list(headers):
			message["headers"] = headers
		await self._send(message)
		self.subprotocol = subprotocol
		self.state = WebSocketState.CONNECTED
		if self.on_accept is not None:
			await self.on_accept()

	async def close(self, code: int = CloseCode.NORMAL, reason: str = "") -> None:
		"""
		Close the connection. Before ``accept()`` this rejects the handshake
		(the server answers with HTTP 403). Closing twice is a no-op.
		"""
		if self.state is WebSocketState.CLOSED:
			return
		if self.state is WebSocketState.CONNECTING:
			await self._wait_for_connect()
		self._mark_closed(code, reason)
		# The transport may already be gone (uvicorn raises ClientDisconnected,
		# an OSError subclass). The connection is closed either way.
		with contextlib.suppress(OSError):
			await self._send(
				{"type": "websocket.close", "code": code, "reason": reason}
			)

	async def reject(
		self,
		status: int = 403,
		headers: Iterable[tuple[bytes, bytes]] = (),
		body: bytes = b"",
	) -> None:
		"""
		Refuse the handshake with an HTTP response.

		Uses the ``websocket.http.response`` ASGI extension when the server
		offers it; otherwise falls back to a plain close (HTTP 403).
		"""
		if self.state is not WebSocketState.CONNECTING:
			raise RuntimeError("reject() is only possible before accept().")
		if "websocket.http.response" not in self.scope.get("extensions", {}):
			await self.close()
			return
		await self._wait_for_connect()
		self._mark_closed(CloseCode.POLICY_VIOLATION, "")
		with contextlib.suppress(OSError):
			await self._send(
				{
					"type": "websocket.http.response.start",
					"status": status,
					"headers": list(headers),
				}
			)
			await self._send({"type": "websocket.http.response.body", "body": body})

	def _mark_closed(self, code: int, reason: str) -> None:
		self.state = WebSocketState.CLOSED
		self.close_code = code
		self.close_reason = reason

	# Receiving.

	async def receive(self) -> str | bytes:
		"""Return the next data frame. Raise WebSocketDisconnect when it ends."""
		if self.state is WebSocketState.CONNECTING:
			raise RuntimeError("Call accept() before receiving data.")
		if self.state is WebSocketState.CLOSED:
			raise WebSocketDisconnect(self.close_code or CloseCode.NORMAL)
		message = await self._receive()
		if message["type"] == "websocket.disconnect":
			self._mark_closed(
				message.get("code", CloseCode.NORMAL), message.get("reason") or ""
			)
			raise WebSocketDisconnect(
				self.close_code or CloseCode.NORMAL, self.close_reason
			)
		if message["type"] != "websocket.receive":
			raise RuntimeError(f"Unexpected ASGI message {message['type']!r}.")
		# Servers may send both keys with one of them set to None.
		if (text := message.get("text")) is not None:
			return text
		return message.get("bytes") or b""

	async def receive_text(self) -> str:
		data = await self.receive()
		if not isinstance(data, str):
			raise TypeError("Expected a text frame, got a binary frame.")
		return data

	async def receive_bytes(self) -> bytes:
		data = await self.receive()
		if not isinstance(data, bytes):
			raise TypeError("Expected a binary frame, got a text frame.")
		return data

	async def receive_json(self) -> Any:
		data = await self.receive()
		return json.loads(data)

	def __aiter__(self) -> AsyncIterator[str | bytes]:
		return self.iter_messages()

	async def iter_messages(self) -> AsyncIterator[str | bytes]:
		"""Yield frames until the client disconnects, without raising."""
		while True:
			try:
				yield await self.receive()
			except WebSocketDisconnect:
				return

	async def iter_text(self) -> AsyncIterator[str]:
		async for data in self.iter_messages():
			if not isinstance(data, str):
				raise TypeError("Expected a text frame, got a binary frame.")
			yield data

	async def iter_json(self) -> AsyncIterator[Any]:
		async for data in self.iter_messages():
			yield json.loads(data)

	# Sending.

	async def _send_data(self, message: Message) -> None:
		if self.state is WebSocketState.CONNECTING:
			raise RuntimeError("Call accept() before sending data.")
		if self.state is WebSocketState.CLOSED:
			raise WebSocketDisconnect(self.close_code or CloseCode.NORMAL)
		try:
			await self._send(message)
		except OSError as exc:
			self._mark_closed(CloseCode.GOING_AWAY, "")
			raise WebSocketDisconnect(CloseCode.GOING_AWAY) from exc

	async def send_text(self, data: str) -> None:
		await self._send_data({"type": "websocket.send", "text": data})

	async def send_bytes(self, data: bytes) -> None:
		await self._send_data({"type": "websocket.send", "bytes": data})

	async def send_json(self, data: Any) -> None:
		await self.send_text(
			json.dumps(data, cls=DjangoJSONEncoder, separators=(",", ":"))
		)
