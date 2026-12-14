"""
Test websocket views in-process, without a server, from any test runner.

Works inside Django's ``TestCase`` (async test methods see the test's
transaction) and with pytest::

    from django_asgi_realtime.testing import WebsocketTestClient

    class ChatTests(TestCase):
        async def test_echo(self):
            client = WebsocketTestClient()
            await client.aforce_login(self.user)
            async with client.connect("/ws/chat/lobby/") as ws:
                await ws.send_json({"text": "hi"})
                self.assertEqual(await ws.receive_json(), {"echo": {"text": "hi"}})

            async with client.multiplex("/realtime/") as mux:
                await mux.subscribe("chat:lobby")
                await mux.publish("chat:lobby", {"text": "hi"})
                message = await mux.next("message")
"""

import asyncio
import itertools
import json
from collections.abc import Iterable
from types import TracebackType
from typing import Any, Self

from django.test import AsyncClient

type Message = dict[str, Any]


class WebSocketRejected(Exception):
	"""The handshake was refused with an HTTP response (403 for a plain close)."""

	def __init__(self, status: int, headers: dict[str, str], body: bytes) -> None:
		super().__init__(status)
		self.status = status
		self.headers = headers
		self.body = body


class WebSocketClosed(Exception):
	"""The application closed the connection."""

	def __init__(self, code: int, reason: str = "") -> None:
		super().__init__(code, reason)
		self.code = code
		self.reason = reason


class WebSocketTestSession:
	"""One in-process websocket connection to an ASGI application."""

	def __init__(
		self,
		app: Any,
		path: str,
		*,
		headers: Iterable[tuple[str, str]] = (),
		subprotocols: Iterable[str] = (),
		timeout: float = 2.0,
	) -> None:
		path, _, query = path.partition("?")
		self.timeout = timeout
		self.scope: Message = {
			"type": "websocket",
			"asgi": {"version": "3.0"},
			"http_version": "1.1",
			"scheme": "ws",
			"server": ("testserver", 80),
			"client": ("127.0.0.1", 50000),
			"root_path": "",
			"path": path,
			"raw_path": path.encode(),
			"query_string": query.encode(),
			"headers": [
				(b"host", b"testserver"),
				*((k.lower().encode(), v.encode()) for k, v in headers),
			],
			"subprotocols": list(subprotocols),
			"extensions": {"websocket.http.response": {}},
		}
		self.app = app
		self.to_app: asyncio.Queue[Message] = asyncio.Queue()
		self.from_app: asyncio.Queue[Message] = asyncio.Queue()
		self.task: asyncio.Task[None] | None = None
		self.accept_message: Message | None = None

	@property
	def subprotocol(self) -> str | None:
		return (self.accept_message or {}).get("subprotocol")

	async def __aenter__(self) -> Self:
		self.task = asyncio.create_task(
			self.app(self.scope, self.to_app.get, self.from_app.put)
		)
		await self.to_app.put({"type": "websocket.connect"})
		message = await self._next()
		if message["type"] == "websocket.close":
			await self._finish()
			raise WebSocketRejected(403, {}, b"")
		if message["type"] == "websocket.http.response.start":
			body = await self._next()
			await self._finish()
			headers = {k.decode(): v.decode() for k, v in message.get("headers", [])}
			raise WebSocketRejected(message["status"], headers, body.get("body", b""))
		self.accept_message = message
		return self

	async def __aexit__(
		self,
		exc_type: type[BaseException] | None,
		exc: BaseException | None,
		tb: TracebackType | None,
	) -> None:
		await self.close()

	async def _next(self, timeout: float | None = None) -> Message:
		if self.task is None:
			raise RuntimeError("Use 'async with' to open the connection first.")
		getter = asyncio.ensure_future(self.from_app.get())
		done, _ = await asyncio.wait(
			{getter, self.task},
			timeout=timeout or self.timeout,
			return_when=asyncio.FIRST_COMPLETED,
		)
		if getter in done:
			return getter.result()
		getter.cancel()
		if self.task in done:
			self.task.result()  # re-raise application errors
			raise RuntimeError("The application finished without answering.")
		raise TimeoutError("No message from the application.")

	async def _finish(self, timeout: float | None = None) -> None:
		assert self.task is not None
		await asyncio.wait_for(self.task, timeout or self.timeout)

	async def send_text(self, data: str) -> None:
		await self.to_app.put({"type": "websocket.receive", "text": data})

	async def send_bytes(self, data: bytes) -> None:
		await self.to_app.put({"type": "websocket.receive", "bytes": data})

	async def send_json(self, data: Any) -> None:
		await self.send_text(json.dumps(data))

	async def receive(self, timeout: float | None = None) -> str | bytes:
		"""The next frame. Raise WebSocketClosed if the application closed."""
		message = await self._next(timeout)
		if message["type"] == "websocket.close":
			raise WebSocketClosed(
				message.get("code", 1000), message.get("reason") or ""
			)
		text = message.get("text")
		return text if text is not None else message["bytes"]

	async def receive_json(self, timeout: float | None = None) -> Any:
		return json.loads(await self.receive(timeout))

	async def wait_closed(self, timeout: float | None = None) -> int:
		"""Wait for the application to close; return the close code."""
		message = await self._next(timeout)
		if message["type"] != "websocket.close":
			raise AssertionError(f"Expected a close, got {message}")
		await self._finish(timeout)
		return message.get("code", 1000)

	async def close(self, code: int = 1000) -> None:
		"""Disconnect as the client and wait for the application to finish."""
		if self.task is not None and not self.task.done():
			await self.to_app.put({"type": "websocket.disconnect", "code": code})
			await self._finish()


class MultiplexTestSession:
	"""Speak the multiplexed endpoint's protocol over a test session."""

	def __init__(self, session: WebSocketTestSession) -> None:
		self.session = session
		self._refs = itertools.count(1)
		self._pending: list[Message] = []

	async def call(self, op: str, **fields: Any) -> Message:
		"""Send a request and return its reply, keeping other frames for next()."""
		ref = str(next(self._refs))
		await self.session.send_json({"op": op, "ref": ref, **fields})
		while True:
			frame = await self.session.receive_json()
			if frame.get("op") == "reply" and frame.get("ref") == ref:
				return frame
			self._pending.append(frame)

	async def next(
		self, op: str | None = None, timeout: float | None = None
	) -> Message:
		"""The next pushed frame (``message``, ``presence_diff``...)."""
		for index, frame in enumerate(self._pending):
			if op is None or frame["op"] == op:
				return self._pending.pop(index)
		while True:
			frame = await self.session.receive_json(timeout)
			if op is None or frame["op"] == op:
				return frame
			self._pending.append(frame)

	async def subscribe(self, topic: str, since: str | None = None) -> Message:
		fields: dict[str, Any] = {"topic": topic}
		if since is not None:
			fields["since"] = since
		return await self.call("subscribe", **fields)

	async def unsubscribe(self, topic: str) -> Message:
		return await self.call("unsubscribe", topic=topic)

	async def publish(self, topic: str, data: Any) -> Message:
		return await self.call("publish", topic=topic, data=data)


class _MultiplexContext:
	def __init__(self, session: WebSocketTestSession) -> None:
		self.session = session

	async def __aenter__(self) -> MultiplexTestSession:
		return MultiplexTestSession(await self.session.__aenter__())

	async def __aexit__(
		self,
		exc_type: type[BaseException] | None,
		exc: BaseException | None,
		tb: TracebackType | None,
	) -> None:
		await self.session.__aexit__(exc_type, exc, tb)


class WebsocketTestClient:
	"""
	Open in-process websocket connections, with the session cookies of a
	Django ``AsyncClient`` (so ``aforce_login()`` and ``alogin()`` work).
	"""

	def __init__(self, app: Any = None, *, timeout: float = 2.0) -> None:
		self._app = app
		self.timeout = timeout
		self.http = AsyncClient()

	@property
	def app(self) -> Any:
		if self._app is None:
			from .handler import RealtimeASGIHandler

			self._app = RealtimeASGIHandler()
		return self._app

	async def aforce_login(self, user: Any, backend: str | None = None) -> None:
		await self.http.aforce_login(user, backend)

	async def alogin(self, **credentials: Any) -> bool:
		return await self.http.alogin(**credentials)

	async def alogout(self) -> None:
		await self.http.alogout()

	def _headers(
		self, headers: Iterable[tuple[str, str]], origin: str | None
	) -> list[tuple[str, str]]:
		result = list(headers)
		if cookies := "; ".join(
			f"{name}={morsel.value}" for name, morsel in self.http.cookies.items()
		):
			result.append(("cookie", cookies))
		if origin is not None:
			result.append(("origin", origin))
		return result

	def connect(
		self,
		path: str,
		*,
		headers: Iterable[tuple[str, str]] = (),
		subprotocols: Iterable[str] = (),
		origin: str | None = None,
	) -> WebSocketTestSession:
		return WebSocketTestSession(
			self.app,
			path,
			headers=self._headers(headers, origin),
			subprotocols=subprotocols,
			timeout=self.timeout,
		)

	def multiplex(self, path: str = "/realtime/", **kwargs: Any) -> _MultiplexContext:
		return _MultiplexContext(self.connect(path, **kwargs))


__all__ = [
	"MultiplexTestSession",
	"WebSocketClosed",
	"WebSocketRejected",
	"WebSocketTestSession",
	"WebsocketTestClient",
]
