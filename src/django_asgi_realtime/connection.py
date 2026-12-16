"""
Per-connection supervision: a reader task, a bounded mailbox, direct sends.

Data flows like this::

    ASGI receive -> reader task -> mailbox (bounded) -> WebSocket.receive() -> view
    view -> WebSocket.send_*() -> lock -> ASGI send

The reader keeps draining the socket while the view is busy, so disconnects
and oversized frames are noticed immediately. When the view does not keep
up, the mailbox fills and the reader stops reading (TCP backpressure); when
the client does not keep up, ``send_*()`` waits for the server. Each wait has
a deadline, after which the connection is closed with 1013 (Try Again Later).

Memory matters here: a server holds thousands of these at once. An idle
connection costs one extra task (the reader) and a handful of small objects.
There is no writer task, no output queue and no separate task for the view:
the view runs in the connection's own task inside a cancel scope.
"""

import asyncio
import collections
import contextlib
import dataclasses
import logging
import time
import weakref
from collections.abc import Coroutine
from dataclasses import dataclass
from typing import Any, ClassVar, Self

from .conf import realtime_setting
from .signals import (
	websocket_connected,
	websocket_disconnected,
	websocket_limit_exceeded,
)
from .stats import counters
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


@dataclass(frozen=True, slots=True)
class Limits:
	max_message_size: int
	inbox_size: int
	backpressure_timeout: float
	heartbeat_interval: float | None
	heartbeat_timeout: float | None
	heartbeat_payload: str | None
	disconnect_grace: float
	message_rate: float | None = None
	message_burst: float | None = None

	@classmethod
	def from_settings(cls) -> Self:
		return cls(
			max_message_size=realtime_setting("MAX_MESSAGE_SIZE"),
			inbox_size=realtime_setting("INBOX_SIZE"),
			backpressure_timeout=realtime_setting("BACKPRESSURE_TIMEOUT"),
			heartbeat_interval=realtime_setting("HEARTBEAT_INTERVAL"),
			heartbeat_timeout=realtime_setting("HEARTBEAT_TIMEOUT"),
			heartbeat_payload=realtime_setting("HEARTBEAT_PAYLOAD"),
			disconnect_grace=realtime_setting("DISCONNECT_GRACE"),
			message_rate=realtime_setting("MESSAGE_RATE"),
			message_burst=realtime_setting("MESSAGE_BURST"),
		)


def frame_size(message: Message) -> int:
	"""Size of a data frame in bytes (UTF-8 for text frames)."""
	if (text := message.get("text")) is not None:
		return len(text.encode())
	return len(message.get("bytes") or b"")


class Mailbox:
	"""
	A bounded FIFO for one producer (the reader) and one consumer (the view).

	``asyncio.Queue`` costs about 3 KiB even when empty (three deques and an
	Event). This keeps a deque only while messages are waiting and at most
	one Future per side, which is all a websocket needs.
	"""

	__slots__ = ("_getter", "_items", "_maxsize", "_putter")

	def __init__(self, maxsize: int) -> None:
		self._items: collections.deque[Message] | None = None
		self._maxsize = maxsize
		self._getter: asyncio.Future[None] | None = None
		self._putter: asyncio.Future[None] | None = None

	def __len__(self) -> int:
		return len(self._items) if self._items else 0

	def resize(self, maxsize: int) -> None:
		self._maxsize = maxsize
		self._wake(self._putter)

	@staticmethod
	def _wake(waiter: asyncio.Future[None] | None) -> None:
		if waiter is not None and not waiter.done():
			waiter.set_result(None)

	async def get(self) -> Message:
		while not self._items:
			if self._getter is not None:
				raise RuntimeError(
					"Another task is already receiving from this websocket."
				)
			self._getter = asyncio.get_running_loop().create_future()
			try:
				await self._getter
			finally:
				self._getter = None
		item = self._items.popleft()
		if not self._items:
			self._items = None  # idle connections hold no buffer
		self._wake(self._putter)
		return item

	async def put(self, item: Message) -> None:
		while len(self) >= self._maxsize:
			self._putter = asyncio.get_running_loop().create_future()
			try:
				await self._putter
			finally:
				self._putter = None
		if self._items is None:
			self._items = collections.deque()
		self._items.append(item)
		self._wake(self._getter)


class Connection:
	"""Supervise one websocket connection for its whole lifetime."""

	active: ClassVar[weakref.WeakSet["Connection"]] = weakref.WeakSet()

	def __init__(
		self, scope: Message, receive: Receive, send: Send, limits: Limits
	) -> None:
		self.limits = limits
		self._asgi_receive = receive
		self._asgi_send = send
		self.inbox = Mailbox(limits.inbox_size)
		# Serialises sends from the view and its spawned tasks. asyncio.Lock
		# only allocates its waiters deque when there is contention.
		self._send_lock = asyncio.Lock()
		self.websocket = WebSocket(scope, self.inbox.get, self._send)
		self.websocket.spawner = self.spawn
		self.websocket.on_accept = self._accepted
		# The handshake's HttpRequest, for signal receivers. Set by the handler.
		self.request: Any = None
		self.last_seen = time.monotonic()
		self.accepted_at: float | None = None
		self.done = False
		self._finished: asyncio.Future[None] | None = None
		self._task_group: asyncio.TaskGroup | None = None
		self._view_scope: asyncio.Timeout | None = None
		self._grace: asyncio.TimerHandle | None = None
		self._client_gone = False
		self._disconnect_code: int | None = None
		self._heartbeat: asyncio.Task[None] | None = None
		self._spawned: set[asyncio.Task[Any]] = set()
		# Token bucket for MESSAGE_RATE, filled on the first frame.
		self._tokens = 0.0
		self._refilled: float | None = None

	# Public API.

	async def run[T](self, main: Coroutine[Any, Any, T]) -> T:
		"""Run ``main`` (the middleware chain) next to the reader."""
		Connection.active.add(self)
		try:
			async with asyncio.TaskGroup() as task_group:
				self._task_group = task_group
				reader = task_group.create_task(self._read_loop())
				self._start_heartbeat()
				try:
					result = await main
				finally:
					# Spawned tasks live as long as the connection, not longer.
					for task in (reader, self._heartbeat, *self._spawned):
						if task is not None:
							task.cancel()
			return result
		finally:
			self.done = True
			if self._grace is not None:
				self._grace.cancel()
			if self._finished is not None and not self._finished.done():
				self._finished.set_result(None)
			Connection.active.discard(self)
			if self.accepted_at is not None:
				counters.connections_closed += 1
				await websocket_disconnected.asend_robust(
					sender=Connection,
					websocket=self.websocket,
					request=self.request,
					code=self._close_code(),
					duration=time.monotonic() - self.accepted_at,
				)

	def configure(self, **limits: Any) -> None:
		"""
		Override some limits for this connection, by ``Limits`` field name.

		The handler applies the ones given to ``@websocket(...)`` before the
		view runs.
		"""
		self.limits = dataclasses.replace(self.limits, **limits)
		self.inbox.resize(self.limits.inbox_size)
		self._start_heartbeat()

	async def wait_finished(self) -> None:
		if self.done:
			return
		if self._finished is None:
			self._finished = asyncio.get_running_loop().create_future()
		await asyncio.shield(self._finished)

	async def run_view(self, coro: Coroutine[Any, Any, None]) -> None:
		"""
		Run the websocket view inside a cancel scope, in this same task.

		When the client goes away (or the server aborts), the scope cancels
		only the view; the middleware around it carries on and runs its
		response phase. No extra task per connection.
		"""
		scope = asyncio.timeout(None)
		self._view_scope = scope
		try:
			async with scope:
				await coro
		except TimeoutError:
			if not scope.expired():
				raise  # a TimeoutError raised by the view itself
		finally:
			self._view_scope = None

	def spawn(self, coro: Coroutine[Any, Any, Any]) -> asyncio.Task[Any]:
		if self._task_group is None:
			coro.close()
			raise RuntimeError("The connection is not running.")
		task = self._task_group.create_task(self._guard(coro))
		self._spawned.add(task)
		task.add_done_callback(self._spawned.discard)
		return task

	async def abort(self, code: int, reason: str = "") -> None:
		"""Close from the server side and stop the view."""
		if self.websocket.state is WebSocketState.CONNECTED:
			# Mark it first: further sends from the view now fail fast. Send
			# the close before stopping the view, which may be this very task.
			self.websocket._mark_closed(code, reason)
			await self._send_control(
				{"type": "websocket.close", "code": code, "reason": reason}
			)
		self._stop_view()

	# Tasks.

	async def _read_loop(self) -> None:
		while True:
			message = await self._asgi_receive()
			self.last_seen = time.monotonic()
			if message["type"] == "websocket.receive":
				counters.messages_received += 1
				if frame_size(message) > self.limits.max_message_size:
					await self._exceed(
						"message_size", CloseCode.MESSAGE_TOO_BIG, "Message too big"
					)
					return
				if not self._take_token():
					await self._exceed(
						"message_rate",
						CloseCode.POLICY_VIOLATION,
						"Rate limit exceeded",
					)
					return
			try:
				async with asyncio.timeout(self.limits.backpressure_timeout):
					await self.inbox.put(message)
			except TimeoutError:
				await self._exceed(
					"inbox", CloseCode.TRY_AGAIN_LATER, "Server too busy"
				)
				return
			if message["type"] == "websocket.disconnect":
				# A view blocked in receive() sees the disconnect right away;
				# one busy with something else is stopped after a grace period.
				self._client_gone = True
				self._disconnect_code = message.get("code")
				self._grace = asyncio.get_running_loop().call_later(
					self.limits.disconnect_grace, self._stop_view
				)
				return

	def _needs_heartbeat(self) -> bool:
		# Without a ping to send or a timeout to enforce, a heartbeat task
		# would only wake up for nothing (one task per connection).
		limits = self.limits
		return bool(limits.heartbeat_interval) and (
			limits.heartbeat_payload is not None or limits.heartbeat_timeout is not None
		)

	def _start_heartbeat(self) -> None:
		if (
			self._heartbeat is None
			and self._task_group is not None
			and self._needs_heartbeat()
		):
			self._heartbeat = self._task_group.create_task(self._heartbeat_loop())

	async def _heartbeat_loop(self) -> None:
		# Limits are read on every tick: the view may override them.
		while self._needs_heartbeat():
			await asyncio.sleep(self.limits.heartbeat_interval or 0)
			if self.websocket.state is not WebSocketState.CONNECTED:
				continue
			timeout = self.limits.heartbeat_timeout
			if timeout and time.monotonic() - self.last_seen > timeout:
				await self._exceed(
					"heartbeat", CloseCode.GOING_AWAY, "Heartbeat timeout"
				)
				return
			# Never wait behind a send in progress: the client is busy receiving
			# data anyway, which proves the path is alive.
			if (
				self.limits.heartbeat_payload is not None
				and not self._send_lock.locked()
			):
				await self._send_control(
					{"type": "websocket.send", "text": self.limits.heartbeat_payload}
				)
		self._heartbeat = None

	# Helpers.

	def _take_token(self) -> bool:
		"""Token bucket: ``message_rate`` per second, ``message_burst`` at most."""
		rate = self.limits.message_rate
		if rate is None:
			return True
		burst = self.limits.message_burst or max(rate, 1.0)
		now = self.last_seen
		if self._refilled is None:
			self._tokens = burst
		else:
			self._tokens = min(burst, self._tokens + (now - self._refilled) * rate)
		self._refilled = now
		if self._tokens < 1:
			return False
		self._tokens -= 1
		return True

	async def _exceed(self, limit: str, code: int, reason: str) -> None:
		"""Close because of a limit, telling the monitoring first."""
		counters.limits_exceeded[limit] += 1
		await websocket_limit_exceeded.asend_robust(
			sender=Connection,
			websocket=self.websocket,
			request=self.request,
			limit=limit,
			code=code,
		)
		await self.abort(code, reason)

	async def _accepted(self) -> None:
		self.accepted_at = time.monotonic()
		counters.connections_opened += 1
		await websocket_connected.asend_robust(
			sender=Connection, websocket=self.websocket, request=self.request
		)

	def _close_code(self) -> int:
		if self.websocket.close_code is not None:
			return self.websocket.close_code
		if self._disconnect_code is not None:
			return self._disconnect_code
		return CloseCode.ABNORMAL_CLOSURE

	def _stop_view(self) -> None:
		scope = self._view_scope
		if scope is not None and not scope.expired():
			# Expire the scope now: the view's task is cancelled at its next
			# await, and run_view() turns that into a normal return.
			scope.reschedule(asyncio.get_running_loop().time())

	async def _send(self, message: Message) -> None:
		"""The ``send`` callable that the WebSocket object sees."""
		if self._client_gone:
			raise OSError("The client has disconnected.")
		try:
			async with asyncio.timeout(self.limits.backpressure_timeout):
				async with self._send_lock:
					await self._asgi_send(message)
		except TimeoutError:
			await self._exceed("send", CloseCode.TRY_AGAIN_LATER, "Client too slow")
			raise WebSocketDisconnect(CloseCode.TRY_AGAIN_LATER) from None
		except OSError:
			self._client_gone = True
			raise
		if message["type"] == "websocket.send":
			counters.messages_sent += 1

	async def _send_control(self, message: Message) -> None:
		"""Best effort: a close or ping must not hang a dying connection."""
		if self._client_gone:
			return
		with contextlib.suppress(TimeoutError, OSError):
			async with asyncio.timeout(self.limits.backpressure_timeout):
				async with self._send_lock:
					await self._asgi_send(message)

	async def _guard(self, coro: Coroutine[Any, Any, Any]) -> Any:
		try:
			return await coro
		except WebSocketDisconnect:
			return None
		except Exception:
			logger.exception(
				"Unhandled exception in a task spawned by a websocket view"
			)
			await self.abort(CloseCode.INTERNAL_ERROR, "Internal error")
			return None


async def shutdown_connections(
	code: int = CloseCode.GOING_AWAY, grace: float = 10.0
) -> None:
	"""Close every active connection and wait, at most ``grace`` seconds."""
	connections = list(Connection.active)
	for connection in connections:
		await connection.abort(code, "Server shutdown")
	waiters = [asyncio.ensure_future(c.wait_finished()) for c in connections]
	if waiters:
		_, pending = await asyncio.wait(waiters, timeout=grace)
		for waiter in pending:
			waiter.cancel()
