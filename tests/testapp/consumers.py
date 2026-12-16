from typing import Any

from django_asgi_realtime.consumers import WebSocketConsumer

from .views import events


class EchoConsumer(WebSocketConsumer):
	"""Raw frames, plus a room that only authenticated users may join."""

	async def connect(self) -> None:
		user = await self.request.auser()
		if self.kwargs["room"] == "private" and not user.is_authenticated:
			await self.websocket.close()
			return
		await self.websocket.accept()
		events.append(f"connect:{self.kwargs['room']}")

	async def receive(self, message: Any) -> None:
		events.append(f"receive:{message!r}")
		if isinstance(message, str):
			await self.websocket.send_text(message)
		else:
			await self.websocket.send_bytes(message)

	async def disconnect(self, code: int) -> None:
		events.append(f"disconnect:{code}")


class JsonConsumer(WebSocketConsumer):
	decode_json = True
	limits = {"max_message_size": 64}

	async def receive(self, message: Any) -> None:
		await self.websocket.send_json({"received": message})

	async def disconnect(self, code: int) -> None:
		events.append(f"json-disconnect:{code}")


class NewsConsumer(WebSocketConsumer):
	"""Pushes everything published to "news:<section>"."""

	async def connect(self) -> None:
		await self.websocket.accept()
		await self.listen(f"news:{self.kwargs['section']}")
