"""Start real ASGI servers in a subprocess for end-to-end tests."""

import contextlib
import os
import socket
import subprocess
import sys
import time
from collections.abc import Iterator
from pathlib import Path

APP = "testapp.asgi:application"
TESTS_DIR = Path(__file__).resolve().parent

EXTRA_SERVERS: dict[str, list[str]] = {
	# Daphne serving a project where Channels and django-asgi-realtime coexist.
	"daphne-mixed": [
		"daphne",
		"-b",
		"127.0.0.1",
		"-p",
		"{port}",
		"testapp.asgi_mixed:application",
	],
}

SERVERS: dict[str, list[str]] = {
	"uvicorn-websockets": ["uvicorn", APP, "--ws", "websockets", "--port", "{port}"],
	"uvicorn-wsproto": ["uvicorn", APP, "--ws", "wsproto", "--port", "{port}"],
	"hypercorn": ["hypercorn", APP, "--bind", "127.0.0.1:{port}"],
	"daphne": ["daphne", "-b", "127.0.0.1", "-p", "{port}", APP],
	"granian": [
		"granian",
		"--interface",
		"asgi",
		"--host",
		"127.0.0.1",
		"--port",
		"{port}",
		APP,
	],
}


def free_port() -> int:
	with socket.socket() as sock:
		sock.bind(("127.0.0.1", 0))
		return sock.getsockname()[1]


def wait_for_port(port: int, timeout: float = 15.0) -> None:
	deadline = time.monotonic() + timeout
	while time.monotonic() < deadline:
		with (
			contextlib.suppress(OSError),
			socket.create_connection(("127.0.0.1", port), 0.2),
		):
			return
		time.sleep(0.1)
	raise TimeoutError(f"Server did not open port {port}")


@contextlib.contextmanager
def running_server(name: str, env: dict[str, str] | None = None) -> Iterator[int]:
	"""Run the named server and yield the port it listens on."""
	with server_process(name, env) as (port, _):
		yield port


@contextlib.contextmanager
def server_process(
	name: str, env: dict[str, str] | None = None
) -> Iterator[tuple[int, subprocess.Popen[bytes]]]:
	"""Run the named server and yield its port and process."""
	port = free_port()
	command = [part.format(port=port) for part in {**SERVERS, **EXTRA_SERVERS}[name]]
	executable = Path(sys.executable).parent / command[0]
	full_env = {
		**os.environ,
		"PYTHONPATH": str(TESTS_DIR),
		"DJANGO_SETTINGS_MODULE": "testapp.settings",
		**(env or {}),
	}
	process = subprocess.Popen(
		[str(executable), *command[1:]],
		env=full_env,
		stdout=subprocess.DEVNULL,
		stderr=subprocess.PIPE,
	)
	try:
		wait_for_port(port)
		yield port, process
	finally:
		process.terminate()
		try:
			process.wait(timeout=10)
		except subprocess.TimeoutExpired:
			process.kill()
