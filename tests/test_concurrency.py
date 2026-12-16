"""Phase 3: supervision, limits, backpressure, heartbeat and shutdown."""

import asyncio
import contextlib
import threading
import time
from typing import Any

import pytest
from django.test import override_settings

from django_asgi_realtime.connection import Connection, Limits
from django_asgi_realtime.decorators import websocket
from django_asgi_realtime.handler import RealtimeASGIHandler
from django_asgi_realtime.websocket import WebSocketDisconnect
from testapp import views
from wsdriver import Closed, WebSocketSession

FAST = {"DISCONNECT_GRACE": 0.05, "BACKPRESSURE_TIMEOUT": 0.1}


async def test_disconnect_stops_a_view_that_is_not_reading(app):
	# Given
	views.events.clear()
	with override_settings(REALTIME=FAST):
		async with WebSocketSession(app, "/ws/busy/") as ws:
			# When
			await ws.close()

	# Then
	assert views.events == ["busy-stopped"]


@pytest.mark.parametrize(
	"payload, accepted",
	[
		pytest.param("a" * 10, True, id="ascii-at-limit"),
		pytest.param("a" * 11, False, id="ascii-over-limit"),
		pytest.param("ñ" * 5, True, id="utf8-at-limit"),
		pytest.param("ñ" * 6, False, id="utf8-over-limit"),
	],
)
async def test_max_message_size_is_measured_in_utf8_bytes(app, payload, accepted):
	# Given
	with override_settings(REALTIME={"MAX_MESSAGE_SIZE": 10}):
		async with WebSocketSession(app, "/ws/echo/") as ws:
			# When
			await ws.send_text(payload)
			try:
				result: str | int = await ws.receive()
			except Closed as closed:
				result = closed.code

	# Then
	assert result == (payload if accepted else 1009)


async def test_full_inbox_closes_with_try_again_later(app):
	# Given
	settings = {**FAST, "INBOX_SIZE": 2}
	with override_settings(REALTIME=settings):
		async with WebSocketSession(app, "/ws/busy/") as ws:
			# When
			for n in range(5):
				await ws.send_text(str(n))
			code = await ws.wait_closed()

	# Then
	assert code == 1013


async def test_slow_client_makes_send_fail_with_try_again_later():
	# Given: a server whose send() never completes, like a stalled TCP socket.
	limits = Limits(
		max_message_size=1024,
		inbox_size=4,
		backpressure_timeout=0.1,
		heartbeat_interval=None,
		heartbeat_timeout=None,
		heartbeat_payload=None,
		disconnect_grace=0.05,
	)
	incoming: asyncio.Queue[dict[str, Any]] = asyncio.Queue()
	await incoming.put({"type": "websocket.connect"})
	stalled = asyncio.Event()

	async def stalled_send(message: dict[str, Any]) -> None:
		if message["type"] == "websocket.send":
			await stalled.wait()

	scope = {"type": "websocket", "path": "/", "headers": []}
	connection = Connection(scope, incoming.get, stalled_send, limits)
	outcome: list[int] = []

	async def flood() -> None:
		await connection.websocket.accept()
		try:
			while True:
				await connection.websocket.send_text("x")
		except WebSocketDisconnect as exc:
			outcome.append(exc.code)

	# When
	await asyncio.wait_for(connection.run(connection.run_view(flood())), timeout=2)

	# Then
	assert outcome == [1013]


async def test_heartbeat_sends_pings(app):
	# Given
	settings = {"HEARTBEAT_INTERVAL": 0.02, "HEARTBEAT_PAYLOAD": "ping"}
	with override_settings(REALTIME=settings):
		async with WebSocketSession(app, "/ws/busy/") as ws:
			# When
			frames = [await ws.receive(), await ws.receive()]

	# Then
	assert frames == ["ping", "ping"]


async def test_heartbeat_timeout_closes_silent_clients(app):
	# Given
	settings = {"HEARTBEAT_INTERVAL": 0.02, "HEARTBEAT_TIMEOUT": 0.1, **FAST}
	with override_settings(REALTIME=settings):
		async with WebSocketSession(app, "/ws/busy/") as ws:
			# When
			code = await ws.wait_closed()

	# Then
	assert code == 1001


async def test_heartbeat_timeout_spares_active_clients(app):
	# Given
	settings = {"HEARTBEAT_INTERVAL": 0.02, "HEARTBEAT_TIMEOUT": 0.1}
	with override_settings(REALTIME=settings):
		async with WebSocketSession(app, "/ws/echo/") as ws:
			# When
			for _ in range(10):
				await ws.send_text("still here")
				await ws.receive()
				await asyncio.sleep(0.03)

			# Then
			assert not ws.task.done()


async def echo_each(ws: WebSocketSession, frames: int) -> list[str | int]:
	"""Send frames one by one; collect the echoes, or the close code."""
	received: list[str | int] = []
	try:
		for n in range(frames):
			await ws.send_text(str(n))
			received.append(await ws.receive())
	except Closed as closed:
		received.append(closed.code)
	return received


@pytest.mark.parametrize(
	"frames, outcome",
	[
		pytest.param(3, ["0", "1", "2"], id="within-the-burst"),
		pytest.param(4, ["0", "1", "2", 1008], id="over-the-burst"),
	],
)
async def test_message_rate_allows_a_burst_then_closes(app, frames, outcome):
	# Given
	settings = {"MESSAGE_RATE": 0.1, "MESSAGE_BURST": 3}
	with override_settings(REALTIME=settings):
		async with WebSocketSession(app, "/ws/echo/") as ws:
			# When
			received = await echo_each(ws, frames)

	# Then
	assert received == outcome


async def test_message_rate_refills_over_time(app):
	# Given: one frame at a time, twenty per second.
	settings = {"MESSAGE_RATE": 20, "MESSAGE_BURST": 1}
	with override_settings(REALTIME=settings):
		async with WebSocketSession(app, "/ws/echo/") as ws:
			# When
			replies = []
			for n in range(3):
				await ws.send_text(str(n))
				replies.append(await ws.receive())
				await asyncio.sleep(0.06)

	# Then
	assert replies == ["0", "1", "2"]


@pytest.mark.parametrize(
	"path, outcome",
	[
		pytest.param("/ws/echo/", ["0", "1", "2"], id="project-limits"),
		pytest.param("/ws/limited/", ["0", "1", 1008], id="view-limits"),
	],
)
async def test_a_view_can_override_the_limits(app, path, outcome):
	# Given
	async with WebSocketSession(app, path) as ws:
		# When
		received = await echo_each(ws, 3)

	# Then
	assert received == outcome


async def test_a_view_can_enable_its_own_heartbeat_timeout(app):
	# Given: the project has no heartbeat timeout; /ws/watched/ sets one.
	with override_settings(REALTIME=FAST):
		async with WebSocketSession(app, "/ws/watched/") as ws:
			# When
			code = await ws.wait_closed()

	# Then
	assert code == 1001


def test_unknown_view_limits_are_refused():
	# Given
	async def view(request, websocket):
		pass

	# When / Then
	with pytest.raises(TypeError, match="message_rat"):
		websocket(message_rat=1)(view)


async def test_spawned_task_runs_next_to_the_view(app):
	# Given
	async with WebSocketSession(app, "/ws/ticker/") as ws:
		# When
		await ws.send_text("hello")
		frames = [await ws.receive_json() for _ in range(4)]

	# Then
	assert {"echo": "hello"} in frames
	assert [f for f in frames if "tick" in f] == [{"tick": 0}, {"tick": 1}, {"tick": 2}]


async def test_failing_spawned_task_closes_with_internal_error(app):
	# Given
	async with WebSocketSession(app, "/ws/broken-task/") as ws:
		# When
		code = await ws.wait_closed()

	# Then
	assert code == 1011


async def test_lifespan_shutdown_closes_open_websockets(app):
	# Given
	lifespan_in: asyncio.Queue[dict[str, Any]] = asyncio.Queue()
	lifespan_out: asyncio.Queue[dict[str, Any]] = asyncio.Queue()
	lifespan = asyncio.create_task(
		app({"type": "lifespan"}, lifespan_in.get, lifespan_out.put)
	)
	await lifespan_in.put({"type": "lifespan.startup"})
	assert (await lifespan_out.get())["type"] == "lifespan.startup.complete"

	async with WebSocketSession(app, "/ws/echo/") as ws:
		# When
		await lifespan_in.put({"type": "lifespan.shutdown"})
		code = await ws.wait_closed()

	# Then
	assert code == 1001
	assert (await lifespan_out.get())["type"] == "lifespan.shutdown.complete"
	await lifespan


async def test_spawned_tasks_are_cancelled_when_the_view_returns(app):
	# Given: the ticker view spawns a task and returns once the client leaves.
	async with WebSocketSession(app, "/ws/ticker/") as ws:
		await ws.receive_json()

		# When
		await ws.close()

	# Then
	assert ws.task.done()


async def test_connections_share_a_bounded_set_of_threads():
	# Given: every handshake runs sync middleware code in a thread.
	with override_settings(REALTIME={"THREAD_POOL_SIZE": 3}):
		app = RealtimeASGIHandler()
	threads_before = threading.active_count()

	# When
	async with contextlib.AsyncExitStack() as stack:
		for _ in range(30):
			ws = await stack.enter_async_context(WebSocketSession(app, "/ws/echo/"))
			await ws.send_text("hi")
			await ws.receive()
		threads_while_open = threading.active_count()

	# Then
	assert threads_while_open - threads_before <= 3
	app.sync_executors.shutdown()


@pytest.mark.parametrize(
	"pool_size, blocked",
	[
		pytest.param(1, True, id="one-shared-thread-like-channels"),
		pytest.param(4, False, id="bounded-pool"),
	],
)
async def test_slow_sync_handler_and_other_connections(pool_size, blocked):
	# Given: two connections whose views run sync code, one of them slow.
	with override_settings(REALTIME={"THREAD_POOL_SIZE": pool_size}):
		app = RealtimeASGIHandler()
	async with (
		WebSocketSession(app, "/ws/slow-sync/") as slow,
		WebSocketSession(app, "/ws/slow-sync/") as quick,
	):
		await slow.send_text("0.5")
		await asyncio.sleep(0.05)  # the slow query is running

		# When
		started = time.monotonic()
		await quick.send_text("0")
		await quick.receive()
		waited = time.monotonic() - started
		await slow.receive()

	# Then
	assert (waited > 0.3) is blocked
	app.sync_executors.shutdown()


async def test_async_views_are_never_blocked_by_sync_work(app):
	# Given
	async with (
		WebSocketSession(app, "/ws/slow-sync/") as slow,
		WebSocketSession(app, "/ws/echo/") as echo,
	):
		await slow.send_text("0.5")
		await asyncio.sleep(0.05)

		# When
		started = time.monotonic()
		await echo.send_text("ping")
		await echo.receive()
		waited = time.monotonic() - started
		await slow.receive()

	# Then
	assert waited < 0.1
