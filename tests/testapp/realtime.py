"""Topics of the test project (imported by django_asgi_realtime's autodiscovery)."""

from typing import Any

from django_asgi_realtime.topics import Topic, User, register


@register
class ChatRoom(Topic):
	pattern = "chat:<slug:room>"
	presence = True

	async def authorize(self, user: User, topic: str, params: dict[str, Any]) -> bool:
		return params["room"] != "private" or user.is_authenticated

	async def receive(
		self, user: User, topic: str, params: dict[str, Any], data: Any
	) -> Any:
		author = user.get_username() or "anonymous"
		message_id = await self.broadcast(topic, {"user": author, "text": data["text"]})
		return {"id": message_id}


@register
class Counter(Topic):
	"""Read-only for clients: the server publishes, clients only listen."""

	pattern = "counter:<int:counter_id>"

	async def authorize(self, user: User, topic: str, params: dict[str, Any]) -> bool:
		return params["counter_id"] < 1000


@register
class Feed(Topic):
	"""Live only: reconnecting clients cannot recover what they missed."""

	pattern = "feed:<int:feed_id>"
	history = False

	async def authorize(self, user: User, topic: str, params: dict[str, Any]) -> bool:
		return True
