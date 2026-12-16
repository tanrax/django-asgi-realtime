"""
Presence: who is subscribed to each topic, across every server process.

Each process (a "node") tracks its own connections and shares them over the
pub/sub backend, on an internal topic per user topic:

- ``join``/``leave`` when a local connection subscribes or goes away;
- ``state`` (the node's full list) every ``PRESENCE_INTERVAL`` seconds;
- ``sync`` when a node starts following a topic, so the others answer with
  their state right away instead of at their next heartbeat.

A node that sends nothing for three intervals is considered gone and its
members leave. There is no central store, so it works with every backend.

Lists use Phoenix's format, so a user with two tabs appears once::

    {"42": {"metas": [{"ref": "a1", "username": "ada"}, {"ref": "b2", ...}]}}
"""

import asyncio
import contextvars
import logging
import time
import uuid
import weakref
from collections.abc import Coroutine
from dataclasses import dataclass, field
from typing import Any

from .conf import realtime_setting
from .pubsub import BasePubSub, Subscription, pubsubs

logger = logging.getLogger("django_asgi_realtime.presence")

PRESENCE_PREFIX = "__presence__:"

type Members = dict[str, tuple[str, dict[str, Any]]]  # ref -> (key, meta)
type Grouped = dict[str, dict[str, list[dict[str, Any]]]]  # key -> {"metas": [...]}


@dataclass
class RemoteNode:
	members: Members = field(default_factory=dict)
	seen: float = field(default_factory=time.monotonic)


def group(members: Members) -> Grouped:
	grouped: Grouped = {}
	for ref, (key, meta) in members.items():
		grouped.setdefault(key, {"metas": []})["metas"].append({**meta, "ref": ref})
	return grouped


class PresenceTracker:
	def __init__(
		self,
		backend: BasePubSub,
		*,
		node: str | None = None,
		interval: float = 5.0,
		timeout: float | None = None,
	) -> None:
		self.backend = backend
		self.node = node or uuid.uuid4().hex
		self.interval = interval
		self.timeout = timeout or interval * 3
		self._local: dict[str, Members] = {}
		self._remote: dict[str, dict[str, RemoteNode]] = {}
		self._watchers: dict[str, set[asyncio.Queue[dict[str, Any]]]] = {}
		self._listeners: dict[str, asyncio.Task[None]] = {}
		self._ready: dict[str, asyncio.Event] = {}
		self._heartbeat: asyncio.Task[None] | None = None
		self._lock = asyncio.Lock()

	# Public API.

	async def track(self, topic: str, ref: str, key: str, meta: dict[str, Any]) -> None:
		await self._follow(topic)
		self._local.setdefault(topic, {})[ref] = (key, meta)
		self._notify(topic, joins={ref: (key, meta)})
		await self._send(topic, {"kind": "join", "ref": ref, "key": key, "meta": meta})

	async def untrack(self, topic: str, ref: str) -> None:
		member = self._local.get(topic, {}).pop(ref, None)
		if member is not None:
			self._notify(topic, leaves={ref: member})
			await self._send(topic, {"kind": "leave", "ref": ref})
		await self._unfollow_if_unused(topic)

	def list(self, topic: str) -> Grouped:
		members: Members = dict(self._local.get(topic, {}))
		for remote in self._remote.get(topic, {}).values():
			members.update(remote.members)
		return group(members)

	def count(self, topic: str) -> int:
		"""How many keys (users) are present, however many connections each has."""
		keys = {key for key, _ in self._local.get(topic, {}).values()}
		for remote in self._remote.get(topic, {}).values():
			keys.update(key for key, _ in remote.members.values())
		return len(keys)

	async def watch(self, topic: str) -> asyncio.Queue[dict[str, Any]]:
		"""A queue of ``{"joins": ..., "leaves": ...}`` diffs for ``topic``."""
		await self._follow(topic)
		queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue()
		self._watchers.setdefault(topic, set()).add(queue)
		return queue

	async def unwatch(self, topic: str, queue: asyncio.Queue[dict[str, Any]]) -> None:
		self._watchers.get(topic, set()).discard(queue)
		await self._unfollow_if_unused(topic)

	async def aclose(self) -> None:
		tasks = [
			*self._listeners.values(),
			*([self._heartbeat] if self._heartbeat else []),
		]
		for task in tasks:
			task.cancel()
		await asyncio.gather(*tasks, return_exceptions=True)
		self._listeners.clear()
		self._heartbeat = None

	# Following topics.

	async def _follow(self, topic: str) -> None:
		async with self._lock:
			if topic not in self._listeners:
				ready = self._ready[topic] = asyncio.Event()
				self._listeners[topic] = self._start(
					self._listen(topic, ready), f"presence-{topic}"
				)
			if self._heartbeat is None or self._heartbeat.done():
				self._heartbeat = self._start(
					self._heartbeat_loop(), "presence-heartbeat"
				)
		await self._ready[topic].wait()

	async def _unfollow_if_unused(self, topic: str) -> None:
		async with self._lock:
			if self._local.get(topic) or self._watchers.get(topic):
				return
			self._local.pop(topic, None)
			self._watchers.pop(topic, None)
			self._remote.pop(topic, None)
			self._ready.pop(topic, None)
			listener = self._listeners.pop(topic, None)
		if listener is not None:
			listener.cancel()
			await asyncio.gather(listener, return_exceptions=True)

	def _start(self, coro: Coroutine[Any, Any, None], name: str) -> asyncio.Task[None]:
		# Empty context: see BasePubSub._start_task().
		return asyncio.get_running_loop().create_task(
			coro, name=name, context=contextvars.Context()
		)

	async def _listen(self, topic: str, ready: asyncio.Event) -> None:
		subscription: Subscription = self.backend.subscribe(
			PRESENCE_PREFIX + topic, queue_size=10_000
		)
		try:
			async with subscription:
				ready.set()
				await self._send(topic, {"kind": "sync"})
				async for message in subscription:
					try:
						await self._handle(topic, message.data)
					except Exception:
						logger.exception("Invalid presence message on %s", topic)
		except Exception:
			logger.exception("Presence listener for %s stopped", topic)
		finally:
			# Never leave track()/watch() waiting for a listener that failed.
			ready.set()

	async def _handle(self, topic: str, event: dict[str, Any]) -> None:
		node = event.get("node")
		if node == self.node:
			return
		kind = event.get("kind")
		if kind == "sync":
			if self._local.get(topic):
				await self._send_state(topic)
			return
		remote = self._remote.setdefault(topic, {}).setdefault(node, RemoteNode())
		remote.seen = time.monotonic()
		if kind == "join":
			member = (event["key"], event["meta"])
			remote.members[event["ref"]] = member
			self._notify(topic, joins={event["ref"]: member})
		elif kind == "leave":
			member = remote.members.pop(event["ref"], None)
			if member is not None:
				self._notify(topic, leaves={event["ref"]: member})
		elif kind == "state":
			members: Members = {ref: (key, meta) for ref, key, meta in event["members"]}
			joins = {ref: m for ref, m in members.items() if ref not in remote.members}
			leaves = {ref: m for ref, m in remote.members.items() if ref not in members}
			remote.members = members
			self._notify(topic, joins=joins, leaves=leaves)

	async def _heartbeat_loop(self) -> None:
		while True:
			await asyncio.sleep(self.interval)
			for topic in [t for t, members in self._local.items() if members]:
				await self._send_state(topic)
			deadline = time.monotonic() - self.timeout
			for topic, nodes in list(self._remote.items()):
				for node, remote in list(nodes.items()):
					if remote.seen < deadline:
						del nodes[node]
						self._notify(topic, leaves=remote.members)

	# Helpers.

	async def _send(self, topic: str, event: dict[str, Any]) -> None:
		await self.backend.apublish(
			PRESENCE_PREFIX + topic, {**event, "node": self.node}
		)

	async def _send_state(self, topic: str) -> None:
		members = [
			[ref, key, meta] for ref, (key, meta) in self._local.get(topic, {}).items()
		]
		await self._send(topic, {"kind": "state", "members": members})

	def _notify(
		self, topic: str, *, joins: Members | None = None, leaves: Members | None = None
	) -> None:
		if not joins and not leaves:
			return
		diff = {"joins": group(joins or {}), "leaves": group(leaves or {})}
		for queue in self._watchers.get(topic, ()):
			queue.put_nowait(diff)


class PresenceHandler:
	"""One tracker per pub/sub alias and event loop, like ``pubsubs``."""

	def __init__(self) -> None:
		self._trackers: weakref.WeakKeyDictionary[
			asyncio.AbstractEventLoop, dict[str, PresenceTracker]
		] = weakref.WeakKeyDictionary()

	def __getitem__(self, alias: str) -> PresenceTracker:
		trackers = self._trackers.setdefault(asyncio.get_running_loop(), {})
		backend = pubsubs[alias]
		tracker = trackers.get(alias)
		if tracker is None or tracker.backend is not backend:
			tracker = PresenceTracker(
				backend, interval=realtime_setting("PRESENCE_INTERVAL")
			)
			trackers[alias] = tracker
		return tracker

	async def aclose_all(self) -> None:
		trackers = self._trackers.pop(asyncio.get_running_loop(), {})
		await asyncio.gather(*(tracker.aclose() for tracker in trackers.values()))


presence_trackers = PresenceHandler()
