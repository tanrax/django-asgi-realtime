"""Phase 1: websocket scopes, routing through urls.py and the WebSocket object."""

import pytest
from django.test import AsyncClient

from testapp import views
from wsdriver import Closed, Rejected, WebSocketSession


async def test_echo_returns_text_frames(app):
	# Given
	async with WebSocketSession(app, "/ws/echo/") as ws:
		# When
		await ws.send_text("hello")

		# Then
		assert await ws.receive() == "hello"


async def test_echo_returns_binary_frames(app):
	# Given
	async with WebSocketSession(app, "/ws/echo/") as ws:
		# When
		await ws.send_bytes(b"\x00\x01")

		# Then
		assert await ws.receive() == b"\x00\x01"


async def test_path_converters_reach_the_view(app):
	# Given
	async with WebSocketSession(app, "/ws/chat/lobby/") as ws:
		# When
		greeting = await ws.receive_json()
		await ws.send_json({"text": "hi"})
		reply = await ws.receive_json()

	# Then
	assert greeting == {"room": "lobby", "path": "/ws/chat/lobby/"}
	assert reply == {"room": "lobby", "echo": {"text": "hi"}}


async def test_subprotocol_is_negotiated(app):
	# Given
	session = WebSocketSession(app, "/ws/chat/lobby/", subprotocols=["chat.v1"])

	# When
	async with session as ws:
		accept = ws.accept_message

	# Then
	assert accept is not None
	assert accept["subprotocol"] == "chat.v1"


async def test_client_disconnect_ends_async_iteration(app):
	# Given
	views.events.clear()
	async with WebSocketSession(app, "/ws/echo/") as ws:
		await ws.send_text("ping")
		await ws.receive()

		# When
		await ws.close(code=1001)

	# Then
	assert views.events == ["echo-ended:1001"]


@pytest.mark.parametrize(
	"path, status",
	[
		pytest.param("/ws/missing/", 404, id="unknown-url"),
		pytest.param("/plain/", 404, id="http-only-view"),
		pytest.param("/ws/refuse/", 403, id="view-closes-before-accept"),
	],
)
async def test_handshake_is_rejected(app, path, status):
	# Given
	session = WebSocketSession(app, path)

	# When
	with pytest.raises(Rejected) as rejected:
		await session.__aenter__()

	# Then
	assert rejected.value.status == status


async def test_unhandled_exception_closes_with_internal_error(app):
	# Given
	async with WebSocketSession(app, "/ws/crash/") as ws:
		# When
		with pytest.raises(Closed) as closed:
			await ws.receive()

	# Then
	assert closed.value.code == 1011


async def test_plain_get_to_websocket_url_answers_426():
	# Given
	client = AsyncClient()

	# When
	response = await client.get("/ws/echo/")

	# Then
	assert response.status_code == 426
	assert response["Upgrade"] == "websocket"
