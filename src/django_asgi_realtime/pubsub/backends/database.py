"""
Generic database backend: a message table polled by every process.

This is Rails' Solid Cable approach. It works on any database Django
supports and needs no extra infrastructure, at the cost of latency (up to
``POLL_INTERVAL``) and one query per interval and process while there are
subscribers.
"""

import asyncio
import json
import time
from datetime import timedelta
from typing import Any

from django.db.models import Max
from django.utils import timezone

from ...models import PubSubMessage
from ..base import BasePubSub, Message


class DatabasePubSub(BasePubSub):
	"""
	OPTIONS:

	- ``DATABASE``: Django database alias (``"default"``).
	- ``POLL_INTERVAL``: seconds between polls (0.1).
	- ``BATCH_SIZE``: rows fetched per poll at most (500).
	- ``RETENTION``: seconds messages are kept (86400).
	- ``TRIM_INTERVAL``: seconds between deletions of old messages (60).
	"""

	supports_history = True

	def __init__(self, alias: str, params: dict[str, Any]) -> None:
		super().__init__(alias, params)
		self.database: str = self.options.get("DATABASE", "default")
		self.poll_interval: float = self.options.get("POLL_INTERVAL", 0.1)
		self.batch_size: int = self.options.get("BATCH_SIZE", 500)
		self.retention: float = self.options.get("RETENTION", 86400)
		self.trim_interval: float = self.options.get("TRIM_INTERVAL", 60)
		self._poller: asyncio.Task[None] | None = None
		self._cursor = 0
		# Per topic: the newest id when it got its first local subscriber.
		self._starts: dict[str, int] = {}
		self._last_trim = time.monotonic()

	@property
	def _messages(self) -> Any:
		return PubSubMessage.objects.using(self.database)

	async def _publish(self, topic: str, payload: str) -> str:
		message = await self._messages.acreate(topic=topic, payload=payload)
		return str(message.pk)

	async def _listen(self, topic: str) -> None:
		# Subscribers get what is published from now on (history covers
		# anything older), even if the poller is already running.
		latest = (await self._messages.aaggregate(latest=Max("id")))["latest"] or 0
		self._starts[topic] = latest
		if self._poller is None or self._poller.done():
			self._cursor = latest
			self._poller = self._start_task(self._poll_loop(), f"db-poll-{self.alias}")

	async def _unlisten(self, topic: str) -> None:
		self._starts.pop(topic, None)

	async def _poll_loop(self) -> None:
		while True:
			await asyncio.sleep(self.poll_interval)
			await self._poll_once()
			if time.monotonic() - self._last_trim > self.trim_interval:
				self._last_trim = time.monotonic()
				await self._trim()

	async def _poll_once(self) -> None:
		topics = self.topics
		if not topics:
			return
		rows = self._messages.filter(id__gt=self._cursor, topic__in=topics).order_by(
			"id"
		)
		async for message_id, topic, payload in rows.values_list(
			"id", "topic", "payload"
		)[: self.batch_size]:
			self._cursor = message_id
			if message_id > self._starts.get(topic, message_id):
				self._dispatch_payload(topic, payload, str(message_id))

	async def _trim(self) -> None:
		cutoff = timezone.now() - timedelta(seconds=self.retention)
		await self._messages.filter(created_at__lt=cutoff).adelete()

	async def ahistory(self, topic: str, since: str, limit: int = 100) -> list[Message]:
		rows = self._messages.filter(topic=topic, id__gt=int(since)).order_by("id")
		return [
			Message(topic, json.loads(payload), str(message_id))
			async for message_id, payload in rows.values_list("id", "payload")[:limit]
		]
