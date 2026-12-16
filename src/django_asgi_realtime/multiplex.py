"""
One websocket, many topics: the multiplexed endpoint and its protocol.

Mount it once::

    from django_asgi_realtime.multiplex import endpoint

    urlpatterns = [path("realtime/", endpoint)]

Every frame is a JSON object with an ``op``. Client to server::

    {"op": "subscribe",   "ref": "1", "topic": "chat:42", "since": "17"}
    {"op": "unsubscribe", "ref": "2", "topic": "chat:42"}
    {"op": "publish",     "ref": "3", "topic": "chat:42", "data": {...}}
    {"op": "ping",        "ref": "4"}

Server to client::

    {"op": "reply", "ref": "1", "status": "ok", "response": {...}}
    {"op": "reply", "ref": "1", "status": "error", "response": {"reason": "unauthorized"}}
    {"op": "message", "topic": "chat:42", "id": "18", "data": {...}}
    {"op": "presence_state", "topic": "chat:42", "state": {...}}
    {"op": "presence_diff", "topic": "chat:42", "joins": {...}, "leaves": {...}}

``since`` is the id of the last message the client saw: missed messages are
replayed (when the topic and backend keep history) before live ones, without
duplicates. The reply then says ``{"recovered": 2, "complete": true}``. With
``"complete": false`` some of them could not be replayed (more than
HISTORY_LIMIT, or deleted by retention) and none is: the client must reload
its state. A malformed ``since`` is refused with ``invalid since``.

Invalid JSON closes with 1007, binary frames with 1003, and a subscriber that
falls too far behind with 1013 (reconnect and recover).
"""

import asyncio
import json
import logging
import uuid
from typing import Any

from django.core.exceptions import PermissionDenied
from django.http import HttpRequest

from .conf import realtime_setting
from .decorators import websocket
from .presence import presence_trackers
from .pubsub import (
	BasePubSub,
	InvalidMessageId,
	Message,
	Subscription,
	SubscriptionOverflow,
	pubsubs,
)
from .topics import Topic, User, registry
from .websocket import CloseCode, WebSocket

logger = logging.getLogger("django_asgi_realtime")

SUBPROTOCOL = "django-asgi-realtime.v1"


class ProtocolError(Exception):
	"""A request the server refuses; ``reason`` goes back to the client."""

	def __init__(self, reason: str) -> None:
		super().__init__(reason)
		self.reason = reason


class ActiveSubscription:
	"""One topic a connection is subscribed to, with its forwarding tasks."""

	def __init__(
		self,
		session: "MultiplexSession",
		name: str,
		topic: Topic,
		params: dict[str, Any],
	) -> None:
		self.session = session
		self.name = name
		self.topic = topic
		self.params = params
		self.backend: BasePubSub = pubsubs[topic.pubsub]
		self.subscription: Subscription | None = None
		self.presence_queue: asyncio.Queue[dict[str, Any]] | None = None
		self.tasks: list[asyncio.Task[Any]] = []

	async def start(self, since: str | None, ref: Any) -> None:
		websocket = self.session.websocket
		# Subscribe before reading history: anything published meanwhile is
		# buffered and de-duplicated, so nothing falls in between.
		self.subscription = self.backend.subscribe(self.name)
		await self.subscription.__aenter__()
		missed: list[Message] = []
		response: dict[str, Any] = {"recovered": None}
		if since is not None:
			if self.topic.history and self.backend.supports_history:
				try:
					recovery = await self.backend.arecover(
						self.name, since, realtime_setting("HISTORY_LIMIT")
					)
				except InvalidMessageId:
					raise ProtocolError("invalid since") from None
				missed = recovery.messages
				response = {"recovered": len(missed), "complete": recovery.complete}
			else:
				# Asked to recover, but nothing is kept: messages may be lost.
				response = {"recovered": None, "complete": False}
		await self.session.reply(ref, "ok", response)
		for message in missed:
			await self.session.send_message(message)
		seen = {message.id for message in missed}
		if self.topic.presence:
			tracker = presence_trackers[self.topic.pubsub]
			user = self.session.user
			meta = await self.topic.presence_meta(user, self.session.request)
			await tracker.track(
				self.name, self.session.ref, self.topic.presence_key(user), meta
			)
			self.presence_queue = await tracker.watch(self.name)
			await websocket.send_json(
				{
					"op": "presence_state",
					"topic": self.name,
					"state": tracker.list(self.name),
				}
			)
			self.tasks.append(websocket.spawn(self._forward_presence()))
		self.tasks.append(websocket.spawn(self._forward_messages(seen)))

	async def _forward_messages(self, seen: set[str | None]) -> None:
		assert self.subscription is not None
		try:
			async for message in self.subscription:
				if message.id is not None and message.id in seen:
					seen.discard(message.id)
					continue
				await self.session.send_message(message)
		except SubscriptionOverflow:
			# Too slow: the client reconnects and recovers with "since".
			await self.session.websocket.close(
				CloseCode.TRY_AGAIN_LATER, "Subscriber too slow"
			)

	async def _forward_presence(self) -> None:
		assert self.presence_queue is not None
		while True:
			diff = await self.presence_queue.get()
			await self.session.websocket.send_json(
				{"op": "presence_diff", "topic": self.name, **diff}
			)

	async def stop(self) -> None:
		for task in self.tasks:
			task.cancel()
		await asyncio.gather(*self.tasks, return_exceptions=True)
		if self.subscription is not None:
			await self.subscription.__aexit__(None, None, None)
		if self.topic.presence:
			tracker = presence_trackers[self.topic.pubsub]
			if self.presence_queue is not None:
				await tracker.unwatch(self.name, self.presence_queue)
			await tracker.untrack(self.name, self.session.ref)


class MultiplexSession:
	def __init__(self, request: HttpRequest, websocket: WebSocket) -> None:
		self.request = request
		self.websocket = websocket
		self.ref = uuid.uuid4().hex[:12]
		self.user: User
		self.subscriptions: dict[str, ActiveSubscription] = {}

	async def run(self) -> None:
		self.user = await self.request.auser()  # type: ignore[attr-defined]
		subprotocol = (
			SUBPROTOCOL if SUBPROTOCOL in self.websocket.subprotocols else None
		)
		await self.websocket.accept(subprotocol=subprotocol)
		try:
			async for frame in self.websocket:
				if not isinstance(frame, str):
					await self.websocket.close(
						CloseCode.UNSUPPORTED_DATA, "Expected text frames"
					)
					return
				try:
					request = json.loads(frame)
				except json.JSONDecodeError:
					await self.websocket.close(
						CloseCode.INVALID_PAYLOAD, "Invalid JSON"
					)
					return
				await self.dispatch(request)
		finally:
			for subscription in list(self.subscriptions.values()):
				await subscription.stop()
			self.subscriptions.clear()

	async def dispatch(self, request: Any) -> None:
		if not isinstance(request, dict) or not isinstance(request.get("op"), str):
			await self.reply(None, "error", {"reason": "invalid request"})
			return
		ref = request.get("ref")
		handler = {
			"subscribe": self.subscribe,
			"unsubscribe": self.unsubscribe,
			"publish": self.publish,
			"ping": self.ping,
		}.get(request["op"])
		if handler is None:
			await self.reply(ref, "error", {"reason": "unknown op"})
			return
		try:
			await handler(request, ref)
		except ProtocolError as error:
			await self.reply(ref, "error", {"reason": error.reason})
		except PermissionDenied:
			await self.reply(ref, "error", {"reason": "forbidden"})
		except Exception:
			logger.exception(
				"Error handling %r on %s", request.get("op"), self.request.path
			)
			await self.reply(ref, "error", {"reason": "internal error"})

	# Operations.

	async def subscribe(self, request: dict[str, Any], ref: Any) -> None:
		name = request.get("topic")
		if not isinstance(name, str):
			raise ProtocolError("invalid topic")
		if name in self.subscriptions:
			raise ProtocolError("already subscribed")
		if len(self.subscriptions) >= realtime_setting("MAX_SUBSCRIPTIONS"):
			raise ProtocolError("too many subscriptions")
		resolved = registry.resolve(name)
		if resolved is None:
			raise ProtocolError("unknown topic")
		topic, params = resolved
		since = request.get("since")
		if isinstance(since, int) and not isinstance(since, bool):
			since = str(since)
		if since is not None and not isinstance(since, str):
			raise ProtocolError("invalid since")
		if not await topic.authorize(self.user, name, params):
			raise ProtocolError("unauthorized")
		subscription = ActiveSubscription(self, name, topic, params)
		self.subscriptions[name] = subscription
		try:
			await subscription.start(since, ref)
		except BaseException:
			self.subscriptions.pop(name, None)
			await subscription.stop()
			raise

	async def unsubscribe(self, request: dict[str, Any], ref: Any) -> None:
		subscription = self.subscriptions.pop(request.get("topic"), None)
		if subscription is None:
			raise ProtocolError("not subscribed")
		await subscription.stop()
		await self.reply(ref, "ok", {})

	async def publish(self, request: dict[str, Any], ref: Any) -> None:
		subscription = self.subscriptions.get(request.get("topic"))
		if subscription is None:
			raise ProtocolError("not subscribed")
		response = await subscription.topic.receive(
			self.user, subscription.name, subscription.params, request.get("data")
		)
		await self.reply(ref, "ok", {} if response is None else response)

	async def ping(self, request: dict[str, Any], ref: Any) -> None:
		await self.reply(ref, "ok", {})

	# Sending.

	async def reply(self, ref: Any, status: str, response: Any) -> None:
		await self.websocket.send_json(
			{"op": "reply", "ref": ref, "status": status, "response": response}
		)

	async def send_message(self, message: Message) -> None:
		# Pre-encoded and shared by every subscriber of this process.
		await self.websocket.send_text(message.frame)


@websocket
async def endpoint(request: HttpRequest, websocket: WebSocket) -> None:
	"""The multiplexed endpoint. Mount it once in urls.py."""
	await MultiplexSession(request, websocket).run()
