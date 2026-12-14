"""In-process backend: for development, tests and single-process deployments."""

import itertools
import json
from collections import defaultdict, deque
from typing import Any

from ..base import BasePubSub, Message


class MemoryPubSub(BasePubSub):
	"""
	Deliver messages to subscribers in the same event loop.

	Payloads still go through JSON, so code that works here also works with
	the network backends. Keeps the last ``HISTORY_SIZE`` messages per topic.
	"""

	supports_history = True

	def __init__(self, alias: str, params: dict[str, Any]) -> None:
		super().__init__(alias, params)
		history_size = self.options.get("HISTORY_SIZE", 100)
		self._history: defaultdict[str, deque[tuple[int, str]]] = defaultdict(
			lambda: deque(maxlen=history_size)
		)
		self._ids = itertools.count(1)

	async def _publish(self, topic: str, payload: str) -> str:
		message_id = next(self._ids)
		self._history[topic].append((message_id, payload))
		self._dispatch_payload(topic, payload, str(message_id))
		return str(message_id)

	async def ahistory(self, topic: str, since: str, limit: int = 100) -> list[Message]:
		after = int(since)
		return [
			Message(topic, json.loads(payload), str(message_id))
			for message_id, payload in self._history.get(topic, ())
			if message_id > after
		][:limit]
