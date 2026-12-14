"""Living with Channels: in both directions, in-process and under Daphne."""

import importlib
import json

import pytest
from websockets.asyncio.client import connect

from django_asgi_realtime.testing import WebSocketRejected, WebSocketTestSession
from servers import running_server

pytestmark = pytest.mark.django_db(transaction=True)

LAYOUTS = [
	pytest.param("testapp.asgi_mixed", id="realtime-with-channels-fallback"),
	pytest.param("testapp.asgi_channels", id="channels-router-with-realtime"),
]


@pytest.fixture(params=LAYOUTS)
def mixed_app(request):
	return importlib.import_module(request.param).application


async def test_channels_consumer_still_answers(mixed_app):
	# Given
	async with WebSocketTestSession(mixed_app, "/ws/legacy/") as ws:
		# When
		await ws.send_json({"hello": "channels"})
		reply = await ws.receive_json()

	# Then
	assert reply == {"legacy": {"hello": "channels"}}


async def test_realtime_views_and_topics_still_answer(mixed_app):
	# Given
	async with WebSocketTestSession(mixed_app, "/ws/echo/") as ws:
		# When
		await ws.send_text("hello realtime")
		reply = await ws.receive()

	# Then
	assert reply == "hello realtime"


async def test_unknown_urls_are_rejected(mixed_app):
	# Given
	session = WebSocketTestSession(mixed_app, "/ws/nowhere/")

	# When / Then
	with pytest.raises((WebSocketRejected, ValueError)):
		async with session:
			pass


@pytest.mark.servers
@pytest.mark.parametrize(
	"path, payload, expected",
	[
		pytest.param(
			"/ws/legacy/", '{"a": 1}', {"legacy": {"a": 1}}, id="channels-consumer"
		),
		pytest.param(
			"/ws/chat/lobby/",
			'{"a": 1}',
			{"room": "lobby", "echo": {"a": 1}},
			id="realtime-view",
		),
	],
)
async def test_daphne_serves_the_mixed_project(path, payload, expected):
	# Given

	with running_server("daphne-mixed") as port:
		async with connect(f"ws://127.0.0.1:{port}{path}") as ws:
			if path.startswith("/ws/chat/"):
				await ws.recv()  # greeting

			# When
			await ws.send(payload)
			reply = json.loads(await ws.recv())

	# Then
	assert reply == expected
