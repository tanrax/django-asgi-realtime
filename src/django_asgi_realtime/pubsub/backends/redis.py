"""Redis backend: PUBLISH/SUBSCRIBE, plus optional history in Redis Streams."""

import asyncio
import json
import logging
import re
from typing import Any

import redis.asyncio as redis
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import ResponseError

from ..base import BasePubSub, InvalidMessageId, Message

STREAM_ID = re.compile(r"^([0-9]{1,20})-([0-9]{1,20})$")
MAX_SEQUENCE = 2**64 - 1

logger = logging.getLogger("django_asgi_realtime.pubsub")


def parse_stream_id(message_id: str) -> tuple[int, int]:
	"""``"<milliseconds>-<sequence>"`` as a tuple that sorts like Redis does."""
	match = STREAM_ID.match(message_id) if isinstance(message_id, str) else None
	if match is None or max(int(match[1]), int(match[2])) > MAX_SEQUENCE:
		raise InvalidMessageId(message_id)
	return int(match[1]), int(match[2])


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

	async def _now(self) -> int:
		"""Redis' clock in milliseconds, the one stream ids come from."""
		seconds, microseconds = await self._redis.time()
		return seconds * 1000 + microseconds // 1000

	async def _last_id(self, topic: str) -> str:
		entries = await self._redis.xrevrange(self._stream(topic), count=1)
		if entries:
			return entries[0][0].decode()
		# No stream yet: any id Redis generates from now on is greater.
		return f"{await self._now() - 1}-{MAX_SEQUENCE}"

	async def _history_intact(self, topic: str, since: str) -> bool:
		after = parse_stream_id(since)
		# A stream expires HISTORY_TTL after its last publish, so one published
		# to after ``since`` cannot have expired before since + HISTORY_TTL.
		ttl_ends = after[0] + self.history_ttl * 1000
		try:
			info = await self._redis.xinfo_stream(self._stream(topic))
		except ResponseError as error:
			if "no such key" not in str(error).lower():
				raise
			# No stream: nothing was published, or it expired. Only the
			# first is possible while the TTL window is open.
			return await self._now() < ttl_ends
		first = info.get("first-entry")
		if first and parse_stream_id(first[0].decode()) <= after:
			# Trimming removes the oldest entries first.
			return True
		# Everything stored is newer than ``since``: complete if no entry was
		# ever trimmed from this stream and no older stream (that expired)
		# could have held messages after ``since``.
		if info.get("entries-added") != info["length"]:
			return False
		started = parse_stream_id(first[0].decode())[0] if first else after[0]
		return started < ttl_ends

	async def ahistory(self, topic: str, since: str, limit: int = 100) -> list[Message]:
		if not self.supports_history:
			return await super().ahistory(topic, since, limit)
		parse_stream_id(since)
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
