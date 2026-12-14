"""A Channels consumer, as found in projects that already use Channels."""

from channels.generic.websocket import AsyncJsonWebsocketConsumer


class LegacyConsumer(AsyncJsonWebsocketConsumer):
	async def receive_json(self, content, **kwargs):
		await self.send_json({"legacy": content})
