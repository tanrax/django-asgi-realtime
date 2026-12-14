"""Phase 6: the public test client, inside Django's TestCase."""

from django.contrib.auth import get_user_model
from django.test import TestCase

from django_asgi_realtime.pubsub import apublish
from django_asgi_realtime.testing import (
	WebSocketClosed,
	WebSocketRejected,
	WebsocketTestClient,
)


class WebsocketTestClientTests(TestCase):
	@classmethod
	def setUpTestData(cls):
		# Only visible inside the TestCase transaction.
		cls.user = get_user_model().objects.create_user("grace", password="secret")

	async def test_force_login_reaches_the_websocket(self):
		# Given
		client = WebsocketTestClient()
		await client.aforce_login(self.user)

		# When
		async with client.connect("/ws/whoami/") as ws:
			data = await ws.receive_json()

		# Then
		self.assertEqual(data, {"username": "grace"})

	async def test_login_with_credentials(self):
		# Given
		client = WebsocketTestClient()

		# When
		logged_in = await client.alogin(username="grace", password="secret")
		async with client.connect("/ws/whoami/") as ws:
			data = await ws.receive_json()

		# Then
		self.assertTrue(logged_in)
		self.assertEqual(data, {"username": "grace"})

	async def test_logout_forgets_the_user(self):
		# Given
		client = WebsocketTestClient()
		await client.aforce_login(self.user)

		# When
		await client.alogout()
		async with client.connect("/ws/whoami/") as ws:
			data = await ws.receive_json()

		# Then
		self.assertEqual(data, {"username": None})

	async def test_multiplex_helpers(self):
		# Given
		client = WebsocketTestClient()
		await client.aforce_login(self.user)

		# When
		async with client.multiplex() as mux:
			subscribed = await mux.subscribe("chat:private")
			published = await mux.publish("chat:private", {"text": "hi"})
			message = await mux.next("message")

		# Then
		self.assertEqual(subscribed["status"], "ok")
		self.assertEqual(published["status"], "ok")
		self.assertEqual(message["data"], {"user": "grace", "text": "hi"})

	async def test_server_side_publish_reaches_the_client(self):
		# Given
		client = WebsocketTestClient()

		# When
		async with client.connect("/ws/news/tech/") as ws:
			await apublish("news:tech", {"headline": "release"})
			data = await ws.receive_json()

		# Then
		self.assertEqual(data, {"headline": "release"})

	async def test_origin_and_rejections(self):
		# Given
		client = WebsocketTestClient()

		# When
		with self.assertRaises(WebSocketRejected) as rejected:
			async with client.connect("/ws/echo/", origin="https://evil.example"):
				pass

		# Then
		self.assertEqual(rejected.exception.status, 403)

	async def test_application_close_is_reported(self):
		# Given
		client = WebsocketTestClient()

		# When
		async with client.connect("/ws/crash/") as ws:
			with self.assertRaises(WebSocketClosed) as closed:
				await ws.receive()

		# Then
		self.assertEqual(closed.exception.code, 1011)
