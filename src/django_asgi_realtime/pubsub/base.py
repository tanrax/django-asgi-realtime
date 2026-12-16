"""Backend-independent pieces of the pub/sub layer."""

import asyncio
import contextvars
import json
import logging
import re
from abc import ABC, abstractmethod
from collections import defaultdict
from collections.abc import Coroutine
from dataclasses import dataclass, field
from functools import cached_property
from types import TracebackType
from typing import Any, Self

from django.core.serializers.json import DjangoJSONEncoder

from ..signals import subscription_overflowed
from ..stats import counters

logger = logging.getLogger("django_asgi_realtime.pubsub")

MAX_TOPIC_LENGTH = 255
# Integer ids of the memory and SQL backends; 18 digits always fit a bigint.
INTEGER_ID = re.compile(r"^[0-9]{1,18}$")


@dataclass(frozen=True)
class Message:
	"""
	A message delivered to subscribers. ``id`` is set when it can be replayed.

	A backend delivers the same Message object to every local subscriber, so
	the encoded forms below are computed once per process and message, not
	once per subscriber (a broadcast to 10,000 connections encodes once).
	"""

	topic: str
	data: Any
	id: str | None = None
	# The JSON text of ``data`` as it came from the broker, when known.
	payload: str | None = field(default=None, compare=False, repr=False)

	@cached_property
	def json(self) -> str:
		"""``data`` as JSON text."""
		return self.payload if self.payload is not None else encode(self.data)

	@cached_property
	def frame(self) -> str:
		"""The multiplexed endpoint's ``message`` frame for this message."""
		return (
			f'{{"op":"message","topic":{json.dumps(self.topic)},'
			f'"id":{json.dumps(self.id)},"data":{self.json}}}'
		)


@dataclass(frozen=True)
class Recovery:
	"""
	What ``arecover()`` found after an id.

	``complete`` is True when ``messages`` are all the messages published
	after that id. When the backend cannot prove it (more than ``limit``
	messages, or retention may have deleted some), ``complete`` is False and
	``messages`` is empty: a partial replay would leave a silent gap, so the
	client should reload its state instead.
	"""

	messages: list[Message]
	complete: bool


class InvalidMessageId(ValueError):
	"""A message id that this backend could never have produced."""

	def __init__(self, message_id: Any) -> None:
		super().__init__(f"{message_id!r} is not a valid message id.")
		self.message_id = message_id


def parse_integer_id(message_id: str) -> int:
	"""The integer behind an id of the memory and SQL backends."""
	if not isinstance(message_id, str) or not INTEGER_ID.match(message_id):
		raise InvalidMessageId(message_id)
	return int(message_id)


class SubscriptionOverflow(Exception):
	"""The subscriber was too slow and messages were dropped."""

	def __init__(self, topic: str) -> None:
		super().__init__(f"Subscription to {topic!r} overflowed; messages were lost.")
		self.topic = topic


def encode(data: Any) -> str:
	return json.dumps(data, cls=DjangoJSONEncoder, separators=(",", ":"))


def validate_topic(topic: str) -> None:
	if not isinstance(topic, str) or not topic or len(topic) > MAX_TOPIC_LENGTH:
		raise ValueError(
			f"Topics are non-empty strings of at most {MAX_TOPIC_LENGTH} characters."
		)


class Subscription:
	"""
	An async iterator of Message objects for one topic.

	It must be used as an async context manager so that unsubscribing is
	deterministic; an async generator would only clean up when garbage
	collected (see PEP 533)::

	    async with pubsub.subscribe("chat:42") as subscription:
	        async for message in subscription:
	            ...
	"""

	def __init__(self, backend: "BasePubSub", topic: str, queue_size: int) -> None:
		self.backend = backend
		self.topic = topic
		self._queue: asyncio.Queue[Message | None] = asyncio.Queue(queue_size)
		self.overflowed = False
		self._overflow_reported = False
		self._active = False

	async def __aenter__(self) -> Self:
		await self.backend._add_subscription(self)
		self._active = True
		return self

	async def __aexit__(
		self,
		exc_type: type[BaseException] | None,
		exc: BaseException | None,
		tb: TracebackType | None,
	) -> None:
		if self._active:
			self._active = False
			await self.backend._remove_subscription(self)

	def __aiter__(self) -> Self:
		if not self._active:
			raise RuntimeError(
				"Use 'async with backend.subscribe(topic) as sub:' first."
			)
		return self

	async def __anext__(self) -> Message:
		if self.overflowed and self._queue.empty():
			if not self._overflow_reported:
				self._overflow_reported = True
				await subscription_overflowed.asend_robust(
					sender=type(self.backend), backend=self.backend, topic=self.topic
				)
			raise SubscriptionOverflow(self.topic)
		message = await self._queue.get()
		if message is None:
			raise StopAsyncIteration
		return message

	def deliver(self, message: Message) -> None:
		"""Called by the backend, never blocks: a full queue marks an overflow."""
		if self.overflowed:
			return
		try:
			self._queue.put_nowait(message)
		except asyncio.QueueFull:
			self.overflowed = True
			counters.subscriptions_overflowed += 1

	def end(self) -> None:
		"""Stop iteration (the backend is closing)."""
		while self._queue.full():
			self._queue.get_nowait()
		self._queue.put_nowait(None)


class BasePubSub(ABC):
	"""
	Base class for pub/sub backends.

	A backend instance belongs to one event loop. It keeps the local fan-out
	(topic -> subscriptions) and asks the broker to listen to a topic only
	while at least one local subscription exists.
	"""

	supports_history = False

	def __init__(self, alias: str, params: dict[str, Any]) -> None:
		self.alias = alias
		self.options: dict[str, Any] = params.get("OPTIONS", {})
		self.location: str = params.get("LOCATION", "")
		self.queue_size: int = params.get("QUEUE_SIZE", 256)
		self._subscriptions: defaultdict[str, set[Subscription]] = defaultdict(set)
		self._lock = asyncio.Lock()
		self._tasks: set[asyncio.Task[Any]] = set()
		self.closed = False

	# Public API.

	async def apublish(self, topic: str, data: Any) -> str | None:
		"""Publish ``data`` (JSON-serialisable). Return the message id, if any."""
		validate_topic(topic)
		if self.closed:
			raise RuntimeError(f"Pub/sub backend {self.alias!r} is closed.")
		return await self._publish(topic, encode(data))

	def subscribe(self, topic: str, *, queue_size: int | None = None) -> Subscription:
		validate_topic(topic)
		return Subscription(self, topic, queue_size or self.queue_size)

	async def ahistory(self, topic: str, since: str, limit: int = 100) -> list[Message]:
		"""
		Messages published to ``topic`` after the one with id ``since``, oldest
		first and at most ``limit``. Raise InvalidMessageId for a malformed id.
		"""
		raise NotImplementedError(f"{type(self).__name__} does not keep history.")

	async def arecover(self, topic: str, since: str, limit: int = 100) -> Recovery:
		"""
		Every message published to ``topic`` after ``since``, or none and
		``complete=False`` if some of them can no longer be replayed.
		"""
		if not self.supports_history:
			return Recovery([], complete=False)
		messages = await self.ahistory(topic, since, limit + 1)
		# Checked after reading: a trim in between can only make the answer
		# more cautious, never hide a gap.
		if len(messages) > limit or not await self._history_intact(topic, since):
			return Recovery([], complete=False)
		return Recovery(messages, complete=True)

	async def alast_id(self, topic: str) -> str | None:
		"""
		An id to recover from later: ``arecover(topic, id)`` then returns what
		is published to ``topic`` after this call. None without history.
		"""
		validate_topic(topic)
		if not self.supports_history:
			return None
		return await self._last_id(topic)

	async def aclose(self) -> None:
		self.closed = True
		for task in self._tasks:
			task.cancel()
		await asyncio.gather(*self._tasks, return_exceptions=True)
		for subscriptions in self._subscriptions.values():
			for subscription in subscriptions:
				subscription.end()
		self._subscriptions.clear()

	# Hooks for subclasses.

	@abstractmethod
	async def _publish(self, topic: str, payload: str) -> str | None:
		"""Send an already-encoded JSON payload to the broker."""

	async def _last_id(self, topic: str) -> str:
		"""See alast_id(); only called when the backend keeps history."""
		raise NotImplementedError

	async def _history_intact(self, topic: str, since: str) -> bool:
		"""
		Is every message published to ``topic`` after ``since`` still stored?
		Answer False when unsure: the client then reloads its state.
		"""
		return False

	async def _listen(self, topic: str) -> None:  # noqa: B027
		"""The first local subscription to ``topic`` was created."""

	async def _unlisten(self, topic: str) -> None:  # noqa: B027
		"""The last local subscription to ``topic`` went away."""

	# Helpers for subclasses.

	def _dispatch(
		self,
		topic: str,
		data: Any,
		message_id: str | None = None,
		payload: str | None = None,
	) -> None:
		subscriptions = self._subscriptions.get(topic)
		if not subscriptions:
			return
		message = Message(topic, data, message_id, payload)
		for subscription in tuple(subscriptions):
			subscription.deliver(message)

	def _dispatch_payload(
		self, topic: str, payload: str, message_id: str | None = None
	) -> None:
		if topic in self._subscriptions:
			self._dispatch(topic, json.loads(payload), message_id, payload)

	def _start_task(
		self, coro: Coroutine[Any, Any, None], name: str
	) -> asyncio.Task[None]:
		"""
		Start a background task with an empty contextvars context.

		Tasks inherit the context of whoever creates them. The first subscriber
		usually runs inside a connection's ThreadSensitiveContext, whose
		executor is shut down when that connection ends; a listener that
		inherited it would then fail on its next sync_to_async() call.
		"""
		task = asyncio.get_running_loop().create_task(
			self._supervise(coro, name), name=name, context=contextvars.Context()
		)
		self._tasks.add(task)
		task.add_done_callback(self._tasks.discard)
		return task

	async def _supervise(self, coro: Coroutine[Any, Any, None], name: str) -> None:
		try:
			await coro
		except asyncio.CancelledError:
			raise
		except Exception:
			logger.exception("Pub/sub task %s of backend %r crashed", name, self.alias)

	@property
	def topics(self) -> list[str]:
		"""Topics with at least one local subscription."""
		return list(self._subscriptions)

	# Subscription bookkeeping.

	async def _add_subscription(self, subscription: Subscription) -> None:
		async with self._lock:
			first = not self._subscriptions.get(subscription.topic)
			self._subscriptions[subscription.topic].add(subscription)
			if first:
				try:
					await self._listen(subscription.topic)
				except BaseException:
					self._subscriptions.pop(subscription.topic, None)
					raise

	async def _remove_subscription(self, subscription: Subscription) -> None:
		async with self._lock:
			subscriptions = self._subscriptions.get(subscription.topic)
			if subscriptions is None:
				return
			subscriptions.discard(subscription)
			if not subscriptions:
				del self._subscriptions[subscription.topic]
				if not self.closed:
					await self._unlisten(subscription.topic)
