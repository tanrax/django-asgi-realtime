"""Redis backend: PUBLISH/SUBSCRIBE, plus optional history in Redis Streams."""

import asyncio
import json
import logging
from typing import Any

import redis.asyncio as redis
from redis.exceptions import ConnectionError as RedisConnectionError

from ..base import BasePubSub, Message

logger = logging.getLogger("django_asgi_realtime.pubsub")

# Append to the topic's stream and publish "<stream id>\n<payload>" atomically,
# so live messages and replayed ones share the same ids.
PUBLISH_WITH_HISTORY = """
local id = redis.call('XADD', KEYS[1], 'MAXLEN', '~', ARGV[2], '*', 'd', ARGV[1])
redis.call('EXPIRE', KEYS[1], ARGV[3])
redis.call('PUBLISH', KEYS[2], id .. '\\n' .. ARGV[1])
return id
"""


class RedisPubSub(BasePubSub):
	"""
	OPTIONS:

	- ``PREFIX``: prefix for channel and stream names (``"realtime:"``).
	- ``HISTORY_SIZE``: messages kept per topic for recovery; 0 disables it.
	- ``HISTORY_TTL``: seconds an idle topic's history is kept (3600).
	"""

	def __init__(self, alias: str, params: dict[str, Any]) -> None:
		super().__init__(alias, params)
		self.prefix: str = self.options.get("PREFIX", "realtime:")
		self.history_size: int = self.options.get("HISTORY_SIZE", 0)
		self.history_ttl: int = self.options.get("HISTORY_TTL", 3600)
		self.supports_history = self.history_size > 0  # type: ignore[misc]
		self._redis = redis.Redis.from_url(self.location or "redis://localhost:6379/0")
		self._pubsub = self._redis.pubsub(ignore_subscribe_messages=True)
		self._script = self._redis.register_script(PUBLISH_WITH_HISTORY)
		self._reader: asyncio.Task[None] | None = None

	def _channel(self, topic: str) -> str:
		return f"{self.prefix}{topic}"

	def _stream(self, topic: str) -> str:
		return f"{self.prefix}history:{topic}"

	async def _publish(self, topic: str, payload: str) -> str | None:
		if not self.supports_history:
			await self._redis.publish(self._channel(topic), "\n" + payload)
			return None
		message_id = await self._script(
			keys=[self._stream(topic), self._channel(topic)],
			args=[payload, self.history_size, self.history_ttl],
		)
		return message_id.decode()

	async def _listen(self, topic: str) -> None:
		await self._pubsub.subscribe(self._channel(topic))
		if self._reader is None or self._reader.done():
			self._reader = self._start_task(
				self._read_loop(), f"redis-reader-{self.alias}"
			)

	async def _unlisten(self, topic: str) -> None:
		await self._pubsub.unsubscribe(self._channel(topic))

	async def _read_loop(self) -> None:
		backoff = 0.1
		while True:
			try:
				message = await self._pubsub.get_message(
					ignore_subscribe_messages=True, timeout=1.0
				)
			except RedisConnectionError:
				# redis-py reconnects and re-subscribes on the next call.
				# Messages published meanwhile are lost (use history to recover).
				logger.warning(
					"Redis pub/sub connection lost; retrying in %.1fs", backoff
				)
				await asyncio.sleep(backoff)
				backoff = min(backoff * 2, 5.0)
				continue
			backoff = 0.1
			if message is None or message["type"] != "message":
				continue
			topic = message["channel"].decode()[len(self.prefix) :]
			message_id, _, payload = message["data"].decode().partition("\n")
			self._dispatch_payload(topic, payload, message_id or None)

	async def ahistory(self, topic: str, since: str, limit: int = 100) -> list[Message]:
		if not self.supports_history:
			return await super().ahistory(topic, since, limit)
		entries = await self._redis.xrange(
			self._stream(topic), min=f"({since}", count=limit
		)
		return [
			Message(topic, json.loads(fields[b"d"]), entry_id.decode())
			for entry_id, fields in entries
		]

	async def aclose(self) -> None:
		await super().aclose()
		await self._pubsub.aclose()
		await self._redis.aclose()
