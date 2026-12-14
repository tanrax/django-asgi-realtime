"""End-to-end checks against every supported ASGI server."""

import asyncio
import json
import signal
import urllib.request
from typing import Any

import pytest
from websockets.asyncio.client import connect
from websockets.exceptions import ConnectionClosed, InvalidStatus

from backends import (
	POSTGRES,
	POSTGRES_URLS,
	REDIS,
	REDIS_URL,
	SQLITE,
	isolate,
	postgres_label,
)
from servers import SERVERS, running_server, server_process

pytestmark = pytest.mark.servers


@pytest.mark.parametrize("server", [pytest.param(name, id=name) for name in SERVERS])
def test_http_page_is_served(server: str):
	# Given
	with running_server(server) as port:
		# When
		with urllib.request.urlopen(f"http://127.0.0.1:{port}/", timeout=5) as response:
			body = response.read()

	# Then
	assert body == b"ok"


@pytest.mark.parametrize("server", [pytest.param(name, id=name) for name in SERVERS])
async def test_websocket_echo(server: str):
	# Given
	with running_server(server) as port:
		async with connect(f"ws://127.0.0.1:{port}/ws/chat/lobby/") as ws:
			greeting = json.loads(await ws.recv())

			# When
			await ws.send(json.dumps({"text": "hi"}))
			reply = json.loads(await ws.recv())

	# Then
	assert greeting["room"] == "lobby"
	assert reply == {"room": "lobby", "echo": {"text": "hi"}}


@pytest.mark.parametrize("server", [pytest.param(name, id=name) for name in SERVERS])
async def test_unknown_websocket_url_is_rejected(server: str):
	# Given
	with running_server(server) as port:
		# When
		with pytest.raises(InvalidStatus) as rejected:
			async with connect(f"ws://127.0.0.1:{port}/ws/missing/"):
				pass

	# Then
	assert rejected.value.response.status_code in {403, 404}


@pytest.mark.parametrize("server", [pytest.param(name, id=name) for name in SERVERS])
async def test_foreign_origin_is_rejected(server: str):
	# Given
	with running_server(server) as port:
		# When
		with pytest.raises(InvalidStatus) as rejected:
			async with connect(
				f"ws://127.0.0.1:{port}/ws/echo/", origin="https://evil.example"
			):
				pass

	# Then
	assert rejected.value.response.status_code == 403


# What each server does with open websockets on SIGTERM, as of this writing.
# None of them sends lifespan.shutdown while websockets are still open, so
# the 1001 close of RealtimeASGIHandler.shutdown() never gets a chance to run.
SHUTDOWN_BEHAVIOUR = {
	"uvicorn-websockets": 1012,  # the server closes with Service Restart
	"uvicorn-wsproto": 1012,
	"hypercorn": "stays-open",  # waits for the client to leave
	"daphne": "dropped",  # the process exits without a close frame
	"granian": "dropped",  # the worker exits without a close frame
}


@pytest.mark.parametrize(
	"server, expected",
	[pytest.param(name, SHUTDOWN_BEHAVIOUR[name], id=name) for name in SERVERS],
)
async def test_server_shutdown_behaviour(server: str, expected: int | str):
	# Given
	with server_process(server) as (port, process):
		async with connect(f"ws://127.0.0.1:{port}/ws/echo/") as ws:
			await ws.send("hi")
			await ws.recv()

			# When
			process.send_signal(signal.SIGTERM)
			try:
				await asyncio.wait_for(ws.recv(), timeout=3)
				outcome: int | str = "message"
			except TimeoutError:
				outcome = "stays-open"
			except ConnectionClosed as closed:
				outcome = closed.rcvd.code if closed.rcvd else "dropped"

	# Then
	assert outcome == expected


def network_backends() -> list[Any]:
	params = [pytest.param({"BACKEND": SQLITE}, id="sqlite")]
	if REDIS_URL:
		params.append(
			pytest.param({"BACKEND": REDIS, "LOCATION": REDIS_URL}, id="redis")
		)
	for url in POSTGRES_URLS:
		for mode in ("inline", "table"):
			config = {"BACKEND": POSTGRES, "LOCATION": url, "OPTIONS": {"MODE": mode}}
			params.append(pytest.param(config, id=f"{postgres_label(url)}-{mode}"))
	return params


@pytest.mark.parametrize("config", network_backends())
async def test_messages_cross_server_processes(config: dict[str, Any]):
	# Given: two independent server processes sharing one broker.
	env = {"PUBSUB_JSON": json.dumps(isolate(config))}
	with (
		running_server("uvicorn-websockets", env) as port_a,
		running_server("uvicorn-websockets", env) as port_b,
	):
		async with (
			connect(f"ws://127.0.0.1:{port_a}/ws/room/lobby/") as alice,
			connect(f"ws://127.0.0.1:{port_b}/ws/room/lobby/") as bob,
		):
			await asyncio.sleep(0.3)  # both processes are subscribed

			# When
			await alice.send(json.dumps({"text": "across processes"}))
			received = json.loads(await asyncio.wait_for(bob.recv(), 5))

	# Then
	assert received == {"text": "across processes"}
