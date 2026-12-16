"""In-process backend: for development, tests and single-process deployments."""

import json
from collections import defaultdict, deque
from typing import Any

from ..base import BasePubSub, Message, parse_integer_id


class MemoryPubSub(BasePubSub):
	"""
	Deliver messages to subscribers in the same event loop.

	Payloads still go through JSON, so code that works here also works with
	the network backends. Keeps the last ``HISTORY_SIZE`` messages per topic.
	"""

	supports_history = True

	def __init__(self, alias: str, params: dict[str, Any]) -> None:
		super().__init__(alias, params)
		self.history_size: int = self.options.get("HISTORY_SIZE", 100)
		self._history: defaultdict[str, deque[tuple[int, str]]] = defaultdict(
			lambda: deque(maxlen=self.history_size)
		)
		# Per topic: the newest id pushed out of its history.
		self._evicted: dict[str, int] = {}
		self._last = 0

	async def _publish(self, topic: str, payload: str) -> str:
		self._last += 1
		message_id = self._last
		history = self._history[topic]
		if len(history) == history.maxlen:
			# With HISTORY_SIZE = 0 the new message itself is never kept.
			self._evicted[topic] = history[0][0] if history else message_id
		history.append((message_id, payload))
		self._dispatch_payload(topic, payload, str(message_id))
		return str(message_id)

	async def _last_id(self, topic: str) -> str:
		return str(self._last)

	async def _history_intact(self, topic: str, since: str) -> bool:
		return parse_integer_id(since) >= self._evicted.get(topic, 0)

	async def ahistory(self, topic: str, since: str, limit: int = 100) -> list[Message]:
		after = parse_integer_id(since)
		return [
			Message(topic, json.loads(payload), str(message_id))
			for message_id, payload in self._history.get(topic, ())
			if message_id > after
		][:limit]
