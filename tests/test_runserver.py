"""Phase 6: runserver serves websockets (Uvicorn) and static files."""

import asyncio
import json
import os
import subprocess
import sys
import urllib.request
from pathlib import Path
from typing import Any

import pytest
from websockets.asyncio.client import connect

from servers import free_port, wait_for_port

pytestmark = pytest.mark.servers

TESTS_DIR = Path(__file__).resolve().parent


async def first_frame(url: str) -> Any:
	async with connect(url) as ws:
		return json.loads(await ws.recv())


def fetch(url: str) -> bytes:
	with urllib.request.urlopen(url, timeout=5) as response:
		return response.read()


def test_runserver_serves_websockets_http_and_static_files():
	# Given
	port = free_port()
	env = {
		**os.environ,
		"PYTHONPATH": str(TESTS_DIR),
		"DJANGO_SETTINGS_MODULE": "testapp.settings",
	}
	process = subprocess.Popen(
		[
			sys.executable,
			"-m",
			"django",
			"runserver",
			"--noreload",
			f"127.0.0.1:{port}",
		],
		env=env,
		stdout=subprocess.PIPE,
		stderr=subprocess.STDOUT,
		text=True,
	)
	try:
		wait_for_port(port)

		# When
		greeting = asyncio.run(first_frame(f"ws://127.0.0.1:{port}/ws/chat/lobby/"))
		page = fetch(f"http://127.0.0.1:{port}/")
		script = fetch(
			f"http://127.0.0.1:{port}/static/django_asgi_realtime/realtime.js"
		)
	finally:
		process.terminate()
		output, _ = process.communicate(timeout=10)

	# Then
	assert greeting["room"] == "lobby"
	assert page == b"ok"
	assert b"export class Realtime" in script
	assert "Starting ASGI development server (Uvicorn, with websockets)" in output
