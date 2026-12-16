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

from django.db.models import Max, Subquery
from django.utils import timezone

from ...models import PubSubMessage
from ..base import BasePubSub, Message, parse_integer_id


class DatabasePubSub(BasePubSub):
	"""
	OPTIONS:

	- ``DATABASE``: Django database alias (``"default"``).
	- ``POLL_INTERVAL``: seconds between polls (0.1).
	- ``BATCH_SIZE``: rows fetched per poll at most (500).
	- ``RETENTION``: seconds messages are kept (86400). The newest message is
	  always kept, so recovery can tell what was trimmed.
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
		# Keep the newest message: see _history_intact().
		newest = self._messages.order_by("-id").values("id")[:1]
		await self._messages.filter(
			created_at__lt=cutoff, id__lt=Subquery(newest)
		).adelete()

	async def _last_id(self, topic: str) -> str:
		latest = (await self._messages.aaggregate(latest=Max("id")))["latest"]
		return str(latest or 0)

	async def _history_intact(self, topic: str, since: str) -> bool:
		# Ids are shared by all topics and never reused, and trimming removes
		# the oldest rows first: if a row up to since + 1 survives, nothing
		# newer was trimmed. Trimming always keeps the newest row, so an empty
		# table means nothing was ever published (or it was emptied by hand).
		up_to = parse_integer_id(since) + 1
		return (
			await self._messages.filter(id__lte=up_to).aexists()
			or not await self._messages.aexists()
		)

	async def ahistory(self, topic: str, since: str, limit: int = 100) -> list[Message]:
		after = parse_integer_id(since)
		rows = self._messages.filter(topic=topic, id__gt=after).order_by("id")
		return [
			Message(topic, json.loads(payload), str(message_id))
			async for message_id, payload in rows.values_list("id", "payload")[:limit]
		]
