"""Event-style consumers: connect, receive, disconnect and JSON decoding."""

import json

import pytest
from django.test import AsyncClient

from django_asgi_realtime.pubsub import apublish
from testapp import views
from wsdriver import Closed, Rejected, WebSocketSession

pytestmark = pytest.mark.django_db(transaction=True)


async def test_events_are_called_in_order(app):
	# Given
	views.events.clear()
	async with WebSocketSession(app, "/ws/events/lobby/") as ws:
		# When
		await ws.send_text("hi")
		reply = await ws.receive()
		await ws.close(code=1001)

	# Then
	assert reply == "hi"
	assert views.events == ["connect:lobby", "receive:'hi'", "disconnect:1001"]


async def test_connect_can_reject_the_handshake(app):
	# Given
	views.events.clear()
	session = WebSocketSession(app, "/ws/events/private/")

	# When
	with pytest.raises(Rejected) as rejected:
		async with session:
			pass

	# Then
	assert rejected.value.status == 403
	assert views.events == []


@pytest.mark.parametrize(
	"payload, expected",
	[
		pytest.param('{"text": "hi"}', {"text": "hi"}, id="object"),
		pytest.param("[1, 2, 3]", [1, 2, 3], id="array"),
		pytest.param('"plain"', "plain", id="string"),
		pytest.param("null", None, id="null"),
	],
)
async def test_decode_json_hands_parsed_values_to_receive(app, payload, expected):
	# Given
	async with WebSocketSession(app, "/ws/json/") as ws:
		# When
		await ws.send_text(payload)
		reply = await ws.receive_json()

	# Then
	assert reply == {"received": expected}


@pytest.mark.parametrize(
	"send, code",
	[
		pytest.param(lambda ws: ws.send_text("{not json"), 1007, id="invalid-json"),
		pytest.param(lambda ws: ws.send_bytes(b"{}"), 1003, id="binary-frame"),
	],
)
async def test_decode_json_closes_on_bad_input(app, send, code):
	# Given
	views.events.clear()
	async with WebSocketSession(app, "/ws/json/") as ws:
		# When
		await send(ws)
		with pytest.raises(Closed) as closed:
			await ws.receive()

	# Then
	assert closed.value.code == code
	assert views.events == [f"json-disconnect:{code}"]


async def test_consumer_limits_apply_to_its_connections(app):
	# Given: JsonConsumer.limits sets max_message_size to 64 bytes.
	async with WebSocketSession(app, "/ws/json/") as ws:
		# When
		await ws.send_text(json.dumps("a" * 64))
		with pytest.raises(Closed) as closed:
			await ws.receive()

	# Then
	assert closed.value.code == 1009


async def test_plain_get_to_a_consumer_answers_426():
	# Given
	client = AsyncClient()

	# When
	response = await client.get("/ws/json/")

	# Then
	assert response.status_code == 426


async def test_listen_pushes_published_messages(app):
	# Given
	async with WebSocketSession(app, "/ws/news/sports/") as ws:
		# When
		await apublish("news:sports", {"headline": "goal"})
		await apublish("news:weather", {"headline": "rain"})
		await apublish("news:sports", {"headline": "final"})
		received = [await ws.receive_json(), await ws.receive_json()]

	# Then
	assert received == [{"headline": "goal"}, {"headline": "final"}]
