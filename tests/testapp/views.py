import asyncio
import time

from asgiref.sync import sync_to_async
from django.core.exceptions import PermissionDenied
from django.db import DatabaseError, connections
from django.http import Http404, HttpRequest, HttpResponse

from django_asgi_realtime.decorators import websocket
from django_asgi_realtime.pubsub import SubscriptionOverflow, apublish, pubsubs
from django_asgi_realtime.websocket import CloseCode, WebSocket

# Views append here so tests can observe what happened after a disconnect.
events: list[str] = []


@websocket
async def echo(request: HttpRequest, websocket: WebSocket) -> None:
	await websocket.accept()
	async for message in websocket:
		if isinstance(message, str):
			await websocket.send_text(message)
		else:
			await websocket.send_bytes(message)
	events.append(f"echo-ended:{websocket.close_code}")


@websocket
async def chat(request: HttpRequest, websocket: WebSocket, room: str) -> None:
	subprotocol = "chat.v1" if "chat.v1" in websocket.subprotocols else None
	await websocket.accept(subprotocol=subprotocol)
	await websocket.send_json({"room": room, "path": request.path})
	async for data in websocket.iter_json():
		await websocket.send_json({"room": room, "echo": data})


@websocket
async def refuse(request: HttpRequest, websocket: WebSocket) -> None:
	await websocket.close()


@websocket
async def forbidden(request: HttpRequest, websocket: WebSocket) -> None:
	raise PermissionDenied


@websocket
async def missing(request: HttpRequest, websocket: WebSocket) -> None:
	raise Http404


@websocket
async def unauthorized(request: HttpRequest, websocket: WebSocket) -> None:
	await websocket.reject(
		401, headers=[(b"www-authenticate", b"Bearer")], body=b"Log in first"
	)


@websocket
async def crash(request: HttpRequest, websocket: WebSocket) -> None:
	await websocket.accept()
	raise ValueError("boom")


async def plain(request: HttpRequest) -> HttpResponse:
	return HttpResponse("plain http")


@websocket
async def whoami(request: HttpRequest, websocket: WebSocket) -> None:
	user = await request.auser()
	await websocket.accept()
	await websocket.send_json({"username": user.get_username() or None})


@websocket
async def counter(request: HttpRequest, websocket: WebSocket) -> None:
	"""Keep a per-session counter; "save" persists it without disconnecting."""
	await websocket.accept()
	async for command in websocket.iter_text():
		if command == "incr":
			visits = await request.session.aget("visits", 0) + 1
			await request.session.aset("visits", visits)
			await websocket.send_json({"visits": visits})
		elif command == "save":
			await request.session.asave()
			await websocket.send_json({"saved": request.session.session_key})


@websocket
async def busy(request: HttpRequest, websocket: WebSocket) -> None:
	"""Accept and then work for a long time without reading."""
	await websocket.accept()
	try:
		await asyncio.sleep(30)
	finally:
		events.append("busy-stopped")


@websocket(message_rate=1, message_burst=2)
async def limited(request: HttpRequest, websocket: WebSocket) -> None:
	"""An echo whose own limit is stricter than the project's."""
	await echo.websocket_view(request, websocket)


@websocket(heartbeat_interval=0.02, heartbeat_timeout=0.1)
async def watched(request: HttpRequest, websocket: WebSocket) -> None:
	"""A busy view with its own heartbeat timeout."""
	await busy.websocket_view(request, websocket)


@websocket
async def ticker(request: HttpRequest, websocket: WebSocket) -> None:
	"""Push ticks from a sibling task while the view keeps reading."""
	await websocket.accept()

	async def tick() -> None:
		for n in range(3):
			await websocket.send_json({"tick": n})
			await asyncio.sleep(0.01)

	websocket.spawn(tick())
	async for message in websocket.iter_text():
		await websocket.send_json({"echo": message})


@websocket
async def broken_task(request: HttpRequest, websocket: WebSocket) -> None:
	await websocket.accept()

	async def fail() -> None:
		raise RuntimeError("background failure")

	websocket.spawn(fail())
	async for _ in websocket:
		pass


@websocket
async def room(request: HttpRequest, websocket: WebSocket, name: str) -> None:
	"""A minimal chat room: phase 3 (spawn) plus phase 4 (pub/sub)."""
	await websocket.accept()
	topic = f"room:{name}"
	async with pubsubs["default"].subscribe(topic) as subscription:

		async def forward() -> None:
			try:
				async for message in subscription:
					await websocket.send_json(message.data)
			except SubscriptionOverflow:
				# Too slow to keep up: ask the client to reconnect later.
				await websocket.close(CloseCode.TRY_AGAIN_LATER)

		websocket.spawn(forward())
		async for data in websocket.iter_json():
			await apublish(topic, {"text": data["text"]})


@websocket
async def slow_sync(request: HttpRequest, websocket: WebSocket) -> None:
	"""Each frame is a number of seconds of blocking sync work (a slow query)."""
	await websocket.accept()
	async for command in websocket.iter_text():
		await sync_to_async(time.sleep)(float(command))
		await websocket.send_text("done")


def backend_pid(alias: str) -> int:
	with connections[alias].cursor() as cursor:
		cursor.execute("SELECT pg_backend_pid()")
		return cursor.fetchone()[0]


@websocket
async def database_pid(request: HttpRequest, websocket: WebSocket) -> None:
	"""For each alias received, the PID of the server process behind it."""
	await websocket.accept()
	async for alias in websocket.iter_text():
		try:
			pid = await sync_to_async(backend_pid)(alias)
		except DatabaseError as error:
			await websocket.send_json({"error": type(error).__name__})
		else:
			await websocket.send_json({"pid": pid})
