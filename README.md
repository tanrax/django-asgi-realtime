# django-asgi-realtime

[![PyPI](https://img.shields.io/pypi/v/django-asgi-realtime.svg)](https://pypi.org/project/django-asgi-realtime/)
[![Python](https://img.shields.io/pypi/pyversions/django-asgi-realtime.svg)](https://pypi.org/project/django-asgi-realtime/)
[![License](https://img.shields.io/pypi/l/django-asgi-realtime.svg)](https://github.com/tanrax/django-asgi-realtime/blob/main/LICENSE)

WebSockets built into Django, without Django Channels or Daphne.

WebSocket views live in `urls.py` and go through your usual middleware, session and authentication. It includes a pub/sub configured like `CACHES`, multiplexed topics with authorization and presence, per-connection limits, signals and counters for monitoring, a test client, `runserver` with WebSockets and a JavaScript client.

```sh
pip install "django-asgi-realtime[server]"
```

It can coexist with Channels and Daphne in the same project while you migrate.

## What it replaces

| Today, with Channels | With django-asgi-realtime |
|---|---|
| `daphne` (and with it Twisted and Autobahn) | Any ASGI server: Uvicorn, Hypercorn, Granian or Daphne itself |
| `channels`: `ProtocolTypeRouter`, `URLRouter`, `routing.py` | A regular `urls.py`, with `@websocket` or `Consumer.as_view()` |
| `AuthMiddlewareStack`, `SessionMiddlewareStack` | The project's `MIDDLEWARE`, with no extra configuration |
| `AllowedHostsOriginValidator` | Built in: `ALLOWED_HOSTS` and `CSRF_TRUSTED_ORIGINS` |
| `CHANNEL_LAYERS` + `channels-redis` | `PUBSUB`: in-memory, SQLite, database, PostgreSQL or Redis |
| `WebsocketCommunicator` | `WebsocketTestClient`, which works inside Django's `TestCase` |
| Daphne's `runserver` | `runserver` with Uvicorn and Django's autoreloader |
| Your own JavaScript client | `realtime.js`: reconnection with jitter, recovery of missed messages and presence |

You no longer need Twisted or a channel layer. A project on a single machine can use SQLite as a cross-process pub/sub, without Redis.

### Numbers

Measured with Docker, with the server limited to 1 CPU and without WebSocket compression (Daphne does not negotiate it). One run per case.

| Scenario | Daphne + Channels | django-asgi-realtime (Uvicorn) | Improvement |
|---|---|---|---|
| Echo, 100 clients (messages/s) | 9,046 | **47,105** | 5.2 times more |
| Echo: p50 latency | 10.7 ms | **2.1 ms** | 5 times less |
| Room with 200 subscribers at 50 messages/s: CPU | 98% | **27%** | 3.6 times less |
| Room with 200 subscribers: p50 latency | 200 ms (in-memory layer), 567 ms (Redis) | **3.4 ms** (in-memory), **3.6 ms** (Redis) | 60 to 160 times less |
| 2 KB of HTML to 2,000 subscribers, 5 per second | 39% delivered within the window, p50 4.3 s, CPU at 99% | **100% delivered, p50 28 ms, CPU at 24%** | |
| Memory with 2,000 open connections | 134 MiB | **118 MiB** | Tie per connection (~34 KiB) |

## Projects using it

- [Django LiveView](https://django-liveview.andros.dev): real-time, reactive interfaces written in Python, inspired by Phoenix LiveView. It runs on django-asgi-realtime or on Channels.
- [andross-to-do](https://git.andros.dev/andros/andross-to-do): a single-user to-do app with real-time interactions, influenced by Microsoft To Do.
- [django-asgi-realtime-demo-chat](https://github.com/tanrax/django-asgi-realtime-demo-chat): the chat from the [quick start tutorial](#quick-start-tutorial), with rooms, private rooms and presence.

Using it in your project? Open a pull request to add it to the list.

## Getting started

Requires Python 3.12 or later and Django 6.1 or later.

```sh
pip install "django-asgi-realtime[server]"
# or
uv add "django-asgi-realtime[server]"
```

Optional extras:

| Extra | Installs | When you need it |
|---|---|---|
| `server` | Uvicorn | `runserver` with WebSockets, and production |
| `redis` | `redis` | The Redis pub/sub backend |
| `postgres` | `psycopg` | The PostgreSQL pub/sub backend |

Combine them as needed: `pip install "django-asgi-realtime[server,redis]"`. The in-memory, SQLite and database backends need no extra.

```python
# settings.py
INSTALLED_APPS = [
	"django_asgi_realtime",  # before django.contrib.staticfiles, for runserver
	# ...
]
```

```python
# asgi.py
from django_asgi_realtime.asgi import get_asgi_application

application = get_asgi_application()
```

In development, `python manage.py runserver` already serves WebSockets, with Uvicorn and Django's autoreloader (`--wsgi` starts Django's usual server, without WebSockets).

For production, see [Deployment](#deployment).

### Quick start tutorial

[A real-time chat in Django, without Channels](https://en.andros.dev/blog/877489ba/a-real-time-chat-in-django-without-channels/) builds a chat step by step with `realtime.js`: rooms, private rooms between two users and presence, with SQLite as the pub/sub. The full code is in [django-asgi-realtime-demo-chat](https://github.com/tanrax/django-asgi-realtime-demo-chat), ready to run with `docker compose up`.

## Usage

### Events in a view: connect, message and disconnect

```python
# chat/views.py
from django_asgi_realtime.decorators import websocket
from django_asgi_realtime.pubsub import apublish, pubsubs


@websocket
async def chat(request, websocket, room):
	# connect: decide whether to accept the handshake.
	user = await request.auser()
	if not user.is_authenticated:
		await websocket.close()  # rejected with HTTP 403
		return
	await websocket.accept()
	topic = f"chat:{room}"

	async with pubsubs["default"].subscribe(topic) as subscription:

		async def forward():
			# Everything published to the room reaches this client.
			async for message in subscription:
				await websocket.send_text(message.json)

		websocket.spawn(forward())
		try:
			# message: one iteration per frame, JSON already decoded.
			async for data in websocket.iter_json():
				await apublish(topic, {"user": user.username, "text": data["text"]})
		finally:
			# disconnect: also runs if the server stops the view.
			await apublish(topic, {"left": user.username})
```

```python
# chat/urls.py
from django.urls import path

from . import views

urlpatterns = [path("ws/chat/<slug:room>/", views.chat)]
```

A WebSocket view is an `async def` that receives the request, the `websocket` and the URL kwargs. `@websocket` makes it a regular entry in `urls.py`: a plain HTTP request to that URL gets `426 Upgrade Required`. During the connection, middleware can tell it apart from an HTTP request with `hasattr(request, "websocket")`.

### The `websocket` object

| Method or attribute | What it does |
|---|---|
| `await accept(subprotocol=None, headers=())` | Accepts the handshake. `subprotocol` must be one the client offered (`websocket.subprotocols`) |
| `await close(code=1000, reason="")` | Closes the connection. Before `accept()`, it rejects the handshake with HTTP 403 |
| `await reject(status=403, headers=(), body=b"")` | Rejects the handshake with any HTTP response |
| `await receive()` | Next frame, as `str` or `bytes`. Raises `WebSocketDisconnect` when the client leaves |
| `await receive_text()`, `receive_bytes()`, `receive_json()` | The same, checking the frame type or decoding the JSON |
| `async for frame in websocket` | Frames until the client leaves, without raising. Also `iter_text()` and `iter_json()` |
| `await send_text(data)`, `send_bytes(data)`, `send_json(data)` | Sends a frame. `send_json` uses Django's JSON encoder (dates, `Decimal`, `UUID`) |
| `spawn(coro)` | Runs a task next to the view, inside the connection. It is cancelled when the connection ends |
| `state`, `close_code`, `close_reason`, `path`, `subprotocol`, `subprotocols` | The connection's state |

Close codes are in `django_asgi_realtime.websocket.CloseCode` (`NORMAL`, `GOING_AWAY`, `POLICY_VIOLATION`, `TRY_AGAIN_LATER`...). Sending to a client that already left raises `WebSocketDisconnect`, with `code` and `reason`.

The server closes a connection on its own when a [limit](#settings) is exceeded: 1009 for a frame larger than `MAX_MESSAGE_SIZE`, 1008 for a client faster than `MESSAGE_RATE`, 1013 when the view or the client does not keep up (`INBOX_SIZE`, `BACKPRESSURE_TIMEOUT`) and 1001 when `HEARTBEAT_TIMEOUT` expires.

### Refusing a connection

Before `accept()`, a view refuses the connection the same way an HTTP view does, and the client receives Django's response:

```python
from django.core.exceptions import PermissionDenied
from django.http import Http404


@websocket
async def document(request, websocket, pk):
	user = await request.auser()
	doc = await Document.objects.filter(pk=pk).afirst()
	if doc is None:
		raise Http404  # HTTP 404
	if not await doc.can_edit(user):
		raise PermissionDenied  # HTTP 403
	if not request.headers.get("authorization"):
		# Any status, headers and body
		await websocket.reject(
			401, headers=[(b"www-authenticate", b"Bearer")], body=b"Log in first"
		)
		return
	await websocket.accept()
```

Middleware works the same: `LoginRequiredMiddleware` redirects with 302, and a URL with no WebSocket view gets Django's 404. Daphne does not implement the ASGI extension for HTTP responses, so behind Daphne every refusal arrives as a 403.

### Tasks next to the view, and subscribing from a function view

`websocket.spawn()` runs work in parallel with the loop that reads the client: pushing a clock, following a topic, polling something. If the task raises, the connection is closed with 1011. If the client leaves, the task is cancelled.

```python
from django_asgi_realtime.pubsub import SubscriptionOverflow, apublish, pubsubs
from django_asgi_realtime.websocket import CloseCode


@websocket
async def room(request, websocket, name):
	await websocket.accept()
	topic = f"room:{name}"
	async with pubsubs["default"].subscribe(topic) as subscription:

		async def forward():
			try:
				async for message in subscription:
					await websocket.send_text(message.json)
			except SubscriptionOverflow:
				# Too slow to keep up: the client reconnects later
				await websocket.close(CloseCode.TRY_AGAIN_LATER)

		websocket.spawn(forward())
		async for data in websocket.iter_json():
			await apublish(topic, {"text": data["text"]})
```

Each `message` has `topic`, `data` (the decoded value), `id` (when the backend keeps history) and `json` (the JSON text, encoded once per process however many subscribers receive it). A subscription keeps up to `QUEUE_SIZE` messages (256 by default, configurable per `PUBSUB` alias); a subscriber that falls further behind gets `SubscriptionOverflow`.

### The same events in a class

```python
from django_asgi_realtime.consumers import WebSocketConsumer
from django_asgi_realtime.pubsub import apublish


class ChatConsumer(WebSocketConsumer):
	decode_json = True  # receive() gets the parsed JSON

	async def connect(self):
		self.user = await self.request.auser()
		if not self.user.is_authenticated:
			await self.websocket.close()
			return
		self.topic = f"chat:{self.kwargs['room']}"
		await self.websocket.accept()
		await self.listen(self.topic)  # every message published there is forwarded

	async def receive(self, message):
		await apublish(
			self.topic, {"user": self.user.username, "text": message["text"]}
		)

	async def disconnect(self, code):
		await apublish(self.topic, {"left": self.user.username})
```

```python
# chat/urls.py
urlpatterns = [path("ws/chat/<slug:room>/", ChatConsumer.as_view())]
```

- `listen(topic, using="default")` is the previous pattern packaged: it subscribes, forwards in a task and unsubscribes when the connection closes. A subscriber that falls behind is closed with 1013.
- `on_message(message)` decides what to do with each message received through `listen()`. By default it forwards `message.json` as is; override it to filter, transform or render HTML per connection.
- With `decode_json = True`, invalid JSON closes the connection with 1007 and a binary frame with 1003.
- `self.request`, `self.websocket` and `self.kwargs` (URL kwargs) are available in every hook. `disconnect(code)` also runs if the server stops the connection.

### Notifying from the rest of the application

```python
from django.db import transaction
from django.tasks import task

from django_asgi_realtime.pubsub import apublish, publish, publish_on_commit


async def async_view(request):
	await apublish("orders:7", {"status": "paid"})


def sync_view(request):
	publish("orders:7", {"status": "paid"})


def ship(order):
	with transaction.atomic():
		order.status = "shipped"
		order.save()
		# Only after the commit, never for a rolled-back change.
		publish_on_commit(f"orders:{order.customer_id}", {"status": "shipped"})


@task
def build_report(user_id):
	url = render_report(user_id)  # slow work, in a task worker
	publish(f"user:{user_id}", {"report": url})  # works without an event loop
```

- `publish()` works from a worker or a management command without an event loop: it opens a single-use pub/sub connection, publishes and closes it. From async code use `apublish()`; `publish()` refuses to run inside the event loop.
- `publish_on_commit(topic, data, database=None)` waits for the commit of the transaction on that database. Outside a transaction it publishes right away.
- All of them accept `using="alias"` to choose a `PUBSUB` alias. `apublish()` and `publish()` return the message id when the backend keeps history.
- `alast_id(topic)` and `last_id(topic)` return the id to recover from later (see [Recovering missed messages](#recovering-missed-messages)), or `None` without history.
- Data is encoded with Django's JSON encoder. Topics are strings of up to 255 characters.

### One socket, many topics, with authorization and presence

```python
# chat/realtime.py: imported automatically when Django starts
from django.core.exceptions import PermissionDenied

from django_asgi_realtime.topics import Topic, register

from .models import Membership


@register
class ChatRoom(Topic):
	pattern = "chat:<int:room_id>"  # Django path converters
	presence = True  # who is in the room

	async def authorize(self, user, topic, params):
		return await Membership.objects.filter(
			user=user, room_id=params["room_id"]
		).aexists()

	async def receive(self, user, topic, params, data):
		if not data.get("text"):
			raise PermissionDenied  # the client gets an error reply
		await self.broadcast(topic, {"user": user.username, "text": data["text"]})
		return {"delivered": True}  # goes back in the reply
```

```python
# urls.py
from django_asgi_realtime.multiplex import endpoint

urlpatterns = [path("realtime/", endpoint)]
```

```js
import { Realtime } from "/static/django_asgi_realtime/realtime.js";

const room = new Realtime("/realtime/").subscribe("chat:42", {
	onMessage: (data) => render(data),
	onPresence: (users) => renderUsers(users), // [{key, metas}]
	onGap: () => reloadMessages(), // missed messages could not be replayed
});
await room.ready;
await room.publish({ text: "hello" });
```

The client reconnects on its own and, when it comes back, requests the messages it missed. By default a topic lets nobody subscribe: you have to write `authorize()`.

What a `Topic` can define:

| Attribute or hook | Default | What it does |
|---|---|---|
| `pattern` | required | Topic name with Django path converters (`int`, `slug`, `uuid`, `str` and any registered with `register_converter`). `str` stops at `/` |
| `authorize(user, topic, params)` | refuses everyone | May this user subscribe? |
| `receive(user, topic, params, data)` | refuses | A client published `data`. Its return value goes back in the reply; `PermissionDenied` refuses it |
| `presence` | `False` | Tracks who is subscribed and sends joins and leaves to the subscribers |
| `presence_key(user)` | the user's pk, or `"anonymous"` | Groups the connections of one user (tabs, devices) |
| `presence_meta(user, request)` | `{"username": ...}` | Public data the other subscribers see for this connection |
| `history` | `True` | Lets reconnecting clients recover missed messages, if the backend keeps history |
| `pubsub` | `"default"` | `PUBSUB` alias for this topic |
| `broadcast(topic, data)` | | Publishes to every subscriber of the topic |

Topics live in a `realtime.py` module of any installed app, which is imported when Django starts, like `admin.py`. A connection can hold up to `MAX_SUBSCRIPTIONS` topics (100), and recovery replays at most `HISTORY_LIMIT` messages (100).

**The protocol**, for clients other than `realtime.js`. The endpoint accepts the `django-asgi-realtime.v1` subprotocol, and every frame is a JSON object with an `op`:

```text
Client -> server
{"op": "subscribe",   "ref": "1", "topic": "chat:42", "since": "17"}
{"op": "unsubscribe", "ref": "2", "topic": "chat:42"}
{"op": "publish",     "ref": "3", "topic": "chat:42", "data": {...}}
{"op": "ping",        "ref": "4"}

Server -> client
{"op": "reply", "ref": "1", "status": "ok", "response": {"recovered": 2, "complete": true}}
{"op": "reply", "ref": "1", "status": "error", "response": {"reason": "unauthorized"}}
{"op": "message", "topic": "chat:42", "id": "18", "data": {...}}
{"op": "presence_state", "topic": "chat:42", "state": {...}}
{"op": "presence_diff", "topic": "chat:42", "joins": {...}, "leaves": {...}}
```

`since` is the id of the last message the client saw: what it missed is replayed before the live messages, without duplicates, and the reply says how many and whether that is all of them (see [Recovering missed messages](#recovering-missed-messages)). Without `since` the reply is `{"recovered": null}`. Error reasons: `unknown topic`, `unauthorized`, `forbidden`, `invalid topic`, `invalid since`, `already subscribed`, `not subscribed`, `too many subscriptions`, `unknown op`, `invalid request` and `internal error`. Invalid JSON closes the connection with 1007, a binary frame with 1003, and a subscriber that falls too far behind with 1013 (reconnect and recover with `since`).

### Recovering missed messages

When it reconnects, `realtime.js` sends the id of the last message it saw, and the server replays what was published since then before any live message, without duplicates. This needs a topic with `history = True` (the default) and a backend that keeps history: all of them except `RedisPubSub` without `HISTORY_SIZE` and `PostgresPubSub` in `"inline"` mode.

Recovery is all or nothing. When the server cannot replay everything the client missed, because there were more than `HISTORY_LIMIT` messages (100) or retention already deleted some of them, it replays none and answers `{"recovered": 0, "complete": false}`. A partial replay would leave a gap nobody notices; this way the page knows it has to reload its state, and live messages keep coming. On a topic without history the answer is `{"recovered": null, "complete": false}`.

The first subscription has the same problem: whatever is published between rendering the page and subscribing would be lost. Read `alast_id()` in the view **before** loading the data, and pass it to the page as `since`:

```python
from django.shortcuts import render

from django_asgi_realtime.pubsub import alast_id

from .models import ChatMessage


async def room(request, room_id):
	since = await alast_id(f"chat:{room_id}")  # before reading the data
	messages = [m async for m in ChatMessage.objects.filter(room_id=room_id)]
	return render(request, "room.html", {"messages": messages, "since": since})
```

```html
{{ since|json_script:"since" }}
<script type="module">
	import { Realtime } from "/static/django_asgi_realtime/realtime.js";

	new Realtime("/realtime/").subscribe("chat:42", {
		since: JSON.parse(document.getElementById("since").textContent),
		onMessage: (data) => render(data),
		onGap: () => location.reload(), // or fetch the state again
	});
</script>
```

`last_id()` does the same from sync views. Both return `None` when the backend keeps no history, and `realtime.js` then subscribes without `since`. A message published in between may arrive twice (in the data and replayed), so apply messages idempotently, for example by id.

How each backend knows that nothing was deleted, when it answers `complete: true`:

- `MemoryPubSub` remembers the newest message it pushed out of `HISTORY_SIZE` for each topic.
- The SQL backends (`SQLitePubSub`, `DatabasePubSub`, `PostgresPubSub` with `MODE = "table"`) delete by age, oldest first, and always keep the newest message: if a message up to `since` is still in the table, nothing after it was deleted.
- `RedisPubSub` compares `since` with the first entry of the topic's stream, and uses `HISTORY_TTL` to rule out a stream that expired and started again.

When a backend cannot be sure, it answers `complete: false`. From your own views, `await pubsubs[alias].arecover(topic, since, limit=100)` returns the same answer as a `Recovery(messages, complete)`; `ahistory()` returns the messages without checking. A malformed `since` raises `InvalidMessageId` (and gets `invalid since` on the multiplexed endpoint).

### The JavaScript client

`realtime.js` is optional. It has no dependencies and is served by `staticfiles`.

```js
const realtime = new Realtime("/realtime/", {
	minDelay: 500, // reconnection: exponential backoff with full jitter
	maxDelay: 15000,
	pingInterval: 25000, // a connection that does not answer is reopened
	requestTimeout: 10000,
});

realtime.on("open", () => setOnline(true)).on("close", () => setOnline(false));

const room = realtime.subscribe("chat:42", {
	since: "17", // optional: the id from alast_id() when the page was rendered
	onMessage: (data, frame) => render(data),
	onPresence: (users) => renderUsers(users),
	onError: (error) => console.warn(error.reason), // a refused subscription
	onJoin: (reply) => {}, // on every (re)subscription: {recovered, complete}
	onGap: (reply) => reload(), // missed messages could not be replayed
});

try {
	await room.publish({ text: "hello" });
} catch (error) {
	// RealtimeError: error.reason is "forbidden", "timeout", "disconnected"...
}

await room.unsubscribe();
realtime.close(); // no more reconnections
```

`room.presence.list()` returns the current list at any time.

### Without `realtime.js`

Any WebSocket client works, including the browser's `WebSocket`. The session cookie travels with the handshake, so `request.auser()` sees the logged-in user, and the page's `Origin` must pass the [Origin check](#settings). With the `ChatConsumer` from [The same events in a class](#the-same-events-in-a-class):

```js
const scheme = location.protocol === "https:" ? "wss" : "ws";
const socket = new WebSocket(`${scheme}://${location.host}/ws/chat/lobby/`);

socket.addEventListener("open", () => {
	socket.send(JSON.stringify({ text: "hello" }));
});
socket.addEventListener("message", (event) => render(JSON.parse(event.data)));
socket.addEventListener("close", (event) => console.log("closed", event.code));
```

The multiplexed endpoint speaks [the protocol](#one-socket-many-topics-with-authorization-and-presence) above:

```js
const socket = new WebSocket(
	`${scheme}://${location.host}/realtime/`,
	"django-asgi-realtime.v1",
);

socket.addEventListener("open", () => {
	socket.send(JSON.stringify({ op: "subscribe", ref: "1", topic: "chat:42" }));
	socket.send(
		JSON.stringify({ op: "publish", ref: "2", topic: "chat:42", data: { text: "hello" } }),
	);
});
socket.addEventListener("message", (event) => {
	const frame = JSON.parse(event.data);
	if (frame.op === "message") render(frame.data);
	if (frame.op === "reply" && frame.status === "error") console.warn(frame.ref, frame.response.reason);
});
```

What you give up is what `realtime.js` adds: reconnection with backoff, recovery with `since`, the application-level ping, matching replies to requests and keeping the presence list up to date.

### Presence outside topics

The presence tracker can be used directly, for example from a `WebSocketConsumer`. Each process tracks its own connections and shares them with the others through the pub/sub, with no database writes:

```python
import uuid

from django_asgi_realtime.consumers import WebSocketConsumer
from django_asgi_realtime.presence import presence_trackers


class LobbyConsumer(WebSocketConsumer):
	async def connect(self):
		await self.websocket.accept()
		self.tracker = presence_trackers["default"]  # a PUBSUB alias
		self.ref = uuid.uuid4().hex
		user = await self.request.auser()
		await self.tracker.track("lobby", self.ref, str(user.pk), {"tab": "home"})

	async def disconnect(self, code):
		await self.tracker.untrack("lobby", self.ref)
```

- `track(topic, ref, key, meta)` adds a connection (`ref`) to a user (`key`). Calling it again with the same `ref` updates its `meta`.
- `untrack(topic, ref)` removes it, and `list(topic)` returns everyone, grouped by `key`: `{"42": {"metas": [{"ref": ..., "tab": "home"}]}}`.
- `count(topic)` returns how many keys are present, so a user with three tabs counts once. Like `list()`, it only knows the topics this process follows, through `track()` or `watch()`.
- `await watch(topic)` returns an `asyncio.Queue` of `{"joins": ..., "leaves": ...}` changes; release it with `unwatch(topic, queue)`.
- Every process sends its full list every `PRESENCE_INTERVAL` seconds (5); a process that stays silent for three intervals is dropped, so a crashed server does not leave ghosts.

### Choosing the pub/sub

| Deployment | Backend |
|---|---|
| Development, tests or a single process | `MemoryPubSub` (the default) |
| One machine, several processes, no extra services | `SQLitePubSub` (its own file) |
| Several machines with Redis | `RedisPubSub`, with `HISTORY_SIZE` if you want recovery |
| Several machines with PostgreSQL and no Redis | `PostgresPubSub` (batched `LISTEN`/`NOTIFY`), ideally on a dedicated database (`LOCATION`) |
| Any database Django supports, nothing else available | `DatabasePubSub` (polling) |

```python
# One machine, several worker processes, no extra services.
PUBSUB = {
	"default": {
		"BACKEND": "django_asgi_realtime.pubsub.backends.sqlite.SQLitePubSub",
		"LOCATION": BASE_DIR / "pubsub.sqlite3",
	}
}

# Several machines.
PUBSUB = {
	"default": {
		"BACKEND": "django_asgi_realtime.pubsub.backends.redis.RedisPubSub",
		"LOCATION": "redis://localhost:6379/0",
		"OPTIONS": {"HISTORY_SIZE": 100},  # enables recovery after reconnecting
	}
}
```

With more than one process, `MemoryPubSub` will not work: each process would only see its own connections. Presence travels through the pub/sub too, so it works the same with any of the other backends. Like `CACHES`, you can define several aliases and choose one with `using=`.

`OPTIONS` per backend (defaults in parentheses):

| Backend | `LOCATION` | `OPTIONS` |
|---|---|---|
| `memory.MemoryPubSub` | | `HISTORY_SIZE` (100) |
| `sqlite.SQLitePubSub` | Path of the file, required | `POLL_INTERVAL` (0.005 s), `BATCH_SIZE` (1000), `RETENTION` (3600 s), `TRIM_INTERVAL` (60 s), `BUSY_TIMEOUT` (5 s) |
| `redis.RedisPubSub` | Redis URL (`redis://localhost:6379/0`) | `PREFIX` (`"realtime:"`), `HISTORY_SIZE` (0: no history), `HISTORY_TTL` (3600 s) |
| `postgres.PostgresPubSub` | A conninfo string. Without it, `DATABASE` | `DATABASE` (`"default"`), `MODE` (`"inline"`, or `"table"` for history), `CHANNEL`, `TABLE`, `CREATE_TABLE`, `BATCH_INTERVAL` (0.002 s), `RETENTION` (3600 s) |
| `database.DatabasePubSub` | | `DATABASE` (`"default"`), `POLL_INTERVAL` (0.1 s), `BATCH_SIZE` (500), `RETENTION` (86400 s), `TRIM_INTERVAL` (60 s) |

`RETENTION` never deletes the newest message, so recovery can tell what was deleted. `DatabasePubSub`, and `PostgresPubSub` pointed at a Django database, store messages in a table created by `python manage.py migrate django_asgi_realtime`. With `LOCATION`, `PostgresPubSub` creates it itself. Each alias also accepts `QUEUE_SIZE` (256), next to `BACKEND`: the messages a slow subscriber may have waiting.

### Settings

Everything is optional, in a `REALTIME` dictionary:

```python
REALTIME = {"THREAD_POOL_SIZE": 16, "MAX_MESSAGE_SIZE": 256 * 1024}
```

| Key | Default | What it does |
|---|---|---|
| `CHECK_ORIGIN` | `True` | Validates `Origin` against `ALLOWED_HOSTS` and `CSRF_TRUSTED_ORIGINS` |
| `ALLOW_MISSING_ORIGIN` | `True` | Accepts clients that send no `Origin` (non-browser clients; browsers always send it) |
| `MAX_MESSAGE_SIZE` | 1 MiB | Largest frame accepted. Larger ones close the connection with 1009 |
| `MESSAGE_RATE` | `None` | Frames per second a client may send on average. Faster clients are closed with 1008. `None` disables the limit |
| `MESSAGE_BURST` | `None` | Frames a client may send at once above `MESSAGE_RATE`. `None`: one second's worth |
| `INBOX_SIZE` | 32 | Frames received and not yet read by the view |
| `BACKPRESSURE_TIMEOUT` | 10 s | How long the inbox may stay full, or a send may wait for a slow client, before closing with 1013 |
| `HEARTBEAT_INTERVAL` | 20 s | Seconds between heartbeat ticks. `None` disables them |
| `HEARTBEAT_PAYLOAD` | `None` | Text frame sent on every tick (an application-level ping) |
| `HEARTBEAT_TIMEOUT` | `None` | Closes with 1001 if nothing arrives for this long. Only with an application-level ping: protocol pongs do not reach ASGI applications |
| `DISCONNECT_GRACE` | 1 s | After a disconnect, how long a view that is not reading may keep running |
| `MIDDLEWARE` | `None` | Middleware around WebSockets. `None`: `settings.MIDDLEWARE`. All of it must be async-capable |
| `THREAD_POOL_SIZE` | 8 | Threads shared by all connections for their sync code (ORM, sync middleware). Also bounds the database connections they open |
| `DATABASE_CHECK_INTERVAL` | 60 s | How often each of those threads checks its database connections, before running code, as an HTTP request does when it starts. Also after any database error. `None` disables it (see [Database connections](#database-connections)) |
| `MAX_SUBSCRIPTIONS` | 100 | Topics one connection may subscribe to on the multiplexed endpoint |
| `HISTORY_LIMIT` | 100 | Most messages replayed when a client recovers |
| `PRESENCE_INTERVAL` | 5 s | Seconds between presence state broadcasts |
| `SHUTDOWN_TIMEOUT` | 10 s | On ASGI lifespan shutdown, how long to wait for connections to close |

A view can override the limits of its own connections, using the same names in lowercase: `MAX_MESSAGE_SIZE`, `MESSAGE_RATE`, `MESSAGE_BURST`, `INBOX_SIZE`, `BACKPRESSURE_TIMEOUT`, the three `HEARTBEAT_*` and `DISCONNECT_GRACE`. For example, to close silent clients only where they send an application-level ping:

```python
from django_asgi_realtime.consumers import WebSocketConsumer
from django_asgi_realtime.decorators import websocket


@websocket(heartbeat_timeout=60, message_rate=10, message_burst=20)
async def game(request, websocket):
	await websocket.accept()
	async for message in websocket:  # the client sends "ping" every 25 s
		await websocket.send_text(message)


class Upload(WebSocketConsumer):
	limits = {"max_message_size": 16 * 1024 * 1024}
```

The multiplexed endpoint comes from the package, so wrap its view to give it limits. `realtime.js` pings every 25 s, which makes it the natural place for a heartbeat timeout:

```python
from django.urls import path

from django_asgi_realtime.decorators import websocket
from django_asgi_realtime.multiplex import endpoint

urlpatterns = [
	path("realtime/", websocket(heartbeat_timeout=60)(endpoint.websocket_view)),
]
```

Limits apply to each connection: every frame counts towards `MESSAGE_RATE`, including the endpoint's requests and pings, and a client that reconnects starts with a full burst. To limit connections per IP address, use the proxy (`limit_conn` and `limit_req` in nginx).

### Tests

```python
from django.test import TestCase

from django_asgi_realtime.testing import WebSocketRejected, WebsocketTestClient


class ChatTests(TestCase):
	async def test_echo(self):
		client = WebsocketTestClient()
		await client.aforce_login(self.user)  # also alogin() and alogout()
		async with client.connect("/ws/echo/") as ws:  # a view that echoes JSON
			await ws.send_json({"text": "hi"})
			self.assertEqual(await ws.receive_json(timeout=1), {"text": "hi"})

	async def test_anonymous_users_are_refused(self):
		with self.assertRaises(WebSocketRejected) as rejected:
			async with WebsocketTestClient().connect("/ws/chat/lobby/"):
				pass
		self.assertEqual(rejected.exception.status, 403)

	async def test_member_can_chat(self):
		client = WebsocketTestClient()
		await client.aforce_login(self.user)
		async with client.multiplex() as mux:  # "/realtime/" by default
			self.assertEqual((await mux.subscribe("chat:1"))["status"], "ok")
			await mux.publish("chat:1", {"text": "hello"})
			self.assertEqual((await mux.next("message"))["data"]["text"], "hello")
```

- The client runs the application in-process, without a server, and works inside Django's `TestCase`: async tests see the test transaction.
- `connect(path, headers=(), subprotocols=(), origin=None)` opens a connection with the session cookies of the logged-in user.
- A handshake refused with an HTTP response raises `WebSocketRejected` (`status`, `headers`, `body`). If the application closes, `receive()` raises `WebSocketClosed` (`code`, `reason`). `wait_closed()` waits for the close and returns its code.
- On the multiplexed endpoint, `subscribe(topic, since=None)`, `unsubscribe()`, `publish()` and `call(op, **fields)` return the reply, and `next(op)` returns the next pushed frame (`message`, `presence_diff`...).

## Deployment

What it takes to go from a few hundred to tens of thousands of connections in production:

1. Disable WebSocket compression in the ASGI server.
2. One server process per core, each on its own port, load balanced by nginx with `least_conn`.
3. A pub/sub backend that works across processes (see [Choosing the pub/sub](#choosing-the-pubsub)).
4. Raise the open file limits and nginx's connection limits.
5. Keep handlers fast: slow work goes to a task queue.
6. Roll out deployments gradually.
7. Monitor every process: connections, messages and closes caused by limits.

### No compression

Uvicorn and Hypercorn accept `permessage-deflate` by default; Daphne and Granian do not. With compression, each connection keeps a zlib context that roughly doubles its memory, and compressing every message for every client costs CPU during a broadcast.

```bash
uvicorn myproject.asgi:application --ws-per-message-deflate false
```

django-asgi-realtime's `runserver` already starts Uvicorn without compression. The price is more bandwidth: if you send a lot of HTML to a few clients, it may be worth keeping it.

Memory per idle connection, measured with 2,000 open connections:

| Server | Without compression | With compression |
|---|---|---|
| Uvicorn `--ws websockets-sansio` (default since 0.50) | 34 KiB | 67 KiB |
| Uvicorn `--ws wsproto` | 32 KiB | 32 KiB |
| Uvicorn `--ws websockets` (legacy, deprecated) | 42 KiB | more |
| Daphne (never compresses) | 34 KiB | not applicable |
| Granian (never compresses) | ~154 KiB | not applicable |

- `websockets-sansio` creates the zlib context during the handshake, so with compression every idle connection pays for it.
- `wsproto` creates it with the first message: if you need compression, it is the option that uses the least memory for connections that are silent most of the time.
- Granian is very fast at HTTP, but each idle WebSocket took about five times more memory than with Uvicorn.
- Switching memory allocators did not help: `MALLOC_ARENA_MAX=2` changed nothing and jemalloc increased memory usage.

### One process per core, load balanced by nginx

A Python process uses one core. To use more, create processes, not threads. `uvicorn --workers N` shares the socket between processes and lets the operating system distribute connections, and with long-lived connections the distribution is uneven: one process can end up with several times more connections than another, and a broadcast takes as long as the most loaded process. Run one process per port and let nginx balance them:

```bash
for i in $(seq 0 3); do
	uvicorn myproject.asgi:application --host 0.0.0.0 --port $((8000 + i)) \
		--ws-per-message-deflate false &
done
wait -n
```

```nginx
upstream django {
    zone django 64k;          # all nginx workers share the connection counts
    least_conn;               # new connections go to the least loaded process
    server 127.0.0.1:8000 max_fails=0;   # no 502s while a process restarts
    server 127.0.0.1:8001 max_fails=0;
    server 127.0.0.1:8002 max_fails=0;
    server 127.0.0.1:8003 max_fails=0;
}

server {
    location / {
        proxy_pass http://django;
        proxy_http_version 1.1;
        proxy_set_header Upgrade $http_upgrade;
        proxy_set_header Connection "upgrade";
        proxy_set_header Host $host;
        proxy_set_header X-Forwarded-Proto $scheme;
        proxy_read_timeout 120s;   # above the server's ping interval
    }
}
```

- **Headers.** Without `Upgrade` and `Connection`, nginx speaks HTTP/1.0 to the backend and the handshake fails.
- **Origin behind proxies.** django-asgi-realtime validates the `Origin` of every WebSocket with Django's CSRF rules, scheme included. With `X-Forwarded-Proto` and `SECURE_PROXY_SSL_HEADER`, Django knows the connection is `wss://`. If Django sees the request as plain HTTP (for example, behind two proxies), list every origin that opens a WebSocket in `CSRF_TRUSTED_ORIGINS`, subdomains included, or the handshake is refused with 403.
- **`proxy_read_timeout`.** Set it above the server's ping (Uvicorn sends one every 20 s) and the JavaScript client's ping (25 s). Otherwise, nginx silently drops the connections.
- **Sticky sessions.** Not needed: every message reaches every process through the pub/sub.

### System limits

Each WebSocket is one file descriptor in Django and two in nginx (one to the browser and one to the backend). Docker starts containers with a soft limit of 1024 files, and an nginx with `worker_connections 1024` cannot go beyond about 512 WebSockets.

```nginx
worker_processes auto;
worker_rlimit_nofile 65535;

events {
    worker_connections 16384;
}
```

```yaml
# compose.yaml: in the nginx and Django containers
ulimits:
  nofile: { soft: 65535, hard: 65535 }
```

### Database connections

Each process opens at most `THREAD_POOL_SIZE` database connections (8 by default) for the sync code of its WebSockets, ORM included: with 16 processes, that is up to 128 PostgreSQL connections on top of the HTTP ones. Adjust `max_connections` or use a pooler.

An HTTP request checks its database connections when it starts and closes them when it ends, according to `CONN_MAX_AGE` and `CONN_HEALTH_CHECKS`. A WebSocket can last for hours, and its threads are shared, so their connections outlive any single WebSocket. Without further checks, a connection closed by the database server (an idle timeout, a failover, a restart) would fail every query of the WebSockets using that thread until one of them ended.

So before running sync code, each thread runs Django's own `close_old_connections()` if `DATABASE_CHECK_INTERVAL` seconds (60) have passed since its last check, and always after a database error. What that means for each configuration:

| Database settings | Behaviour |
|---|---|
| `CONN_MAX_AGE = 0` (Django's default) | The thread opens a new connection at most once per interval. A connection that dies within the interval fails one query; the next one reconnects |
| `CONN_MAX_AGE > 0` or `None`, with `CONN_HEALTH_CHECKS = True` | The connection is reused and checked with a ping at most once per interval. A dead connection is replaced without errors, unless it dies within the interval |
| `CONN_MAX_AGE > 0` or `None`, without health checks | A dead connection fails one query; the next one reconnects. The same as in Django's HTTP requests |

```python
DATABASES = {
	"default": {
		# ...
		"CONN_MAX_AGE": None,
		"CONN_HEALTH_CHECKS": True,
	},
}
REALTIME = {"DATABASE_CHECK_INTERVAL": 30}  # below any idle timeout on the way
```

- **Recommended:** persistent connections with health checks, and an interval below the idle timeouts between Django and the database (PgBouncer's `server_idle_timeout`, cloud NAT gateways, firewalls).
- **No cursors across long waits.** Since threads are shared, a connection may be closed or replaced between two sync calls. Do not keep a server-side cursor open (`aiterator()`) while you await something slow, such as sending to the client: load the rows first. Session state (`SET`, temporary tables, advisory locks) does not survive between calls either, as it does not between HTTP requests.
- **Tests.** Inside Django's `TestCase`, WebSocket code runs in the test's thread to see its transaction, and is not checked.
- The checks need asgiref 3.13 or later. With an older version, each WebSocket gets its own thread instead of sharing `THREAD_POOL_SIZE`, and its connections are only checked when it opens and closes.

### Fast handlers

Each connection has its own reader, an async view never blocks another, and sync code is spread across `THREAD_POOL_SIZE` threads. Even so, a slow query delays the connections that share its thread. Anything that takes time belongs in a task that publishes its result when it finishes (see [Notifying from the rest of the application](#notifying-from-the-rest-of-the-application)).

### Rolling deployments and reconnections

- **Shutdown.** No ASGI server notifies the application before closing WebSockets: Uvicorn closes them with 1012, Hypercorn waits for the client to leave, and Granian and Daphne cut them off without a close frame.
- **Reconnection.** `realtime.js` reconnects with exponential backoff and full jitter, so thousands of browsers do not come back in the same second. On reconnect it sends `since` and recovers what it missed if the backend keeps history, or calls `onGap` when it cannot.
- **Gradual rollout.** Restart processes one at a time: with `least_conn`, the reopened connections go to the processes that are still running.

### Monitoring

Each process counts its connections and messages. `get_stats()` returns a snapshot, cheap enough to call from a metrics endpoint or a periodic log line; add up the numbers of every process in your monitoring system:

```python
from django_asgi_realtime.stats import get_stats

get_stats()
# {"connections": 3, "connections_opened": 10, "connections_closed": 7,
#  "messages_received": 120, "messages_sent": 450,
#  "limits_exceeded": {"message_rate": 1}, "subscriptions_overflowed": 0}
```

For individual events there are Django signals in `django_asgi_realtime.signals`. None is sent per message:

| Signal | Arguments | When |
|---|---|---|
| `websocket_connected` | `websocket`, `request` | After `accept()` |
| `websocket_disconnected` | `websocket`, `request`, `code`, `duration` | An accepted connection ended. `code` is 1006 if the client vanished without a close frame; `duration` is in seconds |
| `websocket_limit_exceeded` | `websocket`, `request`, `limit`, `code` | The server is closing the connection because of `limit`: `"message_size"`, `"message_rate"`, `"inbox"`, `"send"` or `"heartbeat"` |
| `subscription_overflowed` | `backend`, `topic` | A pub/sub subscriber fell behind and lost messages. The sender is the backend class |

```python
import logging

from django.dispatch import receiver

from django_asgi_realtime.signals import websocket_limit_exceeded

logger = logging.getLogger(__name__)


@receiver(websocket_limit_exceeded)
async def log_abuse(sender, websocket, request, limit, code, **kwargs):
	user = await request.auser()
	logger.warning("Closed %s for %s (%s)", request.path, user, limit)
```

Receivers are called with `asend_robust()`: an exception is logged and never breaks the connection. Prefer async receivers; sync ones take a thread from `THREAD_POOL_SIZE` for every connection that opens or closes.

### When to consider something else

With tens or hundreds of thousands of connections per machine, a specialized server written in Go or Rust (for example [Centrifugo](https://centrifugal.dev/)) uses less memory per connection than any Python process. In that case Django only publishes and the dedicated server holds the connections. django-asgi-realtime makes sense as long as you want your Django views, middleware, session and permissions to keep deciding what happens on each connection.

## Migrating from Channels

django-asgi-realtime can coexist with Channels in the same project, so you do not have to migrate everything at once: you move one route at a time and Channels keeps handling the rest.

### Coexistence: choosing who goes first

**Option A: django-asgi-realtime first, Channels as a fallback.** URLs that have a WebSocket view in `urls.py` are handled by django-asgi-realtime. Any other WebSocket connection is passed on to the Channels application.

```python
# myproject/asgi.py
import os

import django

os.environ.setdefault("DJANGO_SETTINGS_MODULE", "myproject.settings")
django.setup(set_prefix=False)

from channels.auth import AuthMiddlewareStack  # noqa: E402
from channels.routing import URLRouter  # noqa: E402

from django_asgi_realtime.asgi import get_asgi_application  # noqa: E402
from myproject.routing import websocket_urlpatterns  # noqa: E402

application = get_asgi_application(
	websocket_fallback=AuthMiddlewareStack(URLRouter(websocket_urlpatterns)),
)
```

**Option B: Channels first, django-asgi-realtime last.** If you would rather not touch your existing `ProtocolTypeRouter`, add django-asgi-realtime as the last route:

```python
from channels.routing import ProtocolTypeRouter, URLRouter
from django.urls import re_path

from django_asgi_realtime.asgi import get_asgi_application

realtime = get_asgi_application()

application = ProtocolTypeRouter(
	{
		"http": realtime,
		"lifespan": realtime,
		"websocket": URLRouter([*websocket_urlpatterns, re_path(r"", realtime)]),
	}
)
```

Both options are covered by the test suite, including with Daphne as the server.

- **Daphne** serves a django-asgi-realtime application or a mixed one without problems. It does not implement the `websocket.http.response` extension, so rejections arrive as a generic 403 instead of Django's response.
- **`runserver`.** If you have `daphne` in `INSTALLED_APPS`, its command wins when it comes earlier in the list. Put `django_asgi_realtime` before `daphne` and before `django.contrib.staticfiles` to serve with Uvicorn. If `ASGI_APPLICATION` is set, django-asgi-realtime's `runserver` uses it, so it also starts a mixed application.

### Equivalents

The stack-level replacements are in [What it replaces](#what-it-replaces). In the code:

| Channels | django-asgi-realtime |
|---|---|
| `AsyncWebsocketConsumer` | `WebSocketConsumer` |
| `AsyncJsonWebsocketConsumer` | `WebSocketConsumer` with `decode_json = True` |
| `connect()` / `receive()` / `disconnect(code)` | The same names |
| `self.scope["user"]` | `self.user = await self.request.auser()` |
| `self.scope["url_route"]["kwargs"]` | `self.kwargs` |
| `self.scope["session"]` | `self.request.session` (with `aget`/`aset`/`asave`) |
| `group_add(group, self.channel_name)` + `chat_message` handler | `await self.listen(topic)` + `on_message(message)` |
| `channel_layer.group_send(group, {"type": ...})` | `await apublish(topic, data)` |
| `async_to_sync(channel_layer.group_send)` from sync code | `publish(topic, data)` or `publish_on_commit(...)` |
| `database_sync_to_async` | The ORM's async API, or `sync_to_async` |
| `aclose_old_connections()` | Not needed: each thread checks its connections every `DATABASE_CHECK_INTERVAL` seconds and after errors |
| Single-recipient channels (`channel_name`) | A dedicated topic per user, for example `f"user:{user.pk}"` |

A typical Channels consumer:

```python
import json

from channels.generic.websocket import AsyncWebsocketConsumer


class ChatConsumer(AsyncWebsocketConsumer):
	async def connect(self):
		self.room = self.scope["url_route"]["kwargs"]["room"]
		self.group = f"chat_{self.room}"
		if not self.scope["user"].is_authenticated:
			await self.close()
			return
		await self.channel_layer.group_add(self.group, self.channel_name)
		await self.accept()

	async def disconnect(self, code):
		await self.channel_layer.group_discard(self.group, self.channel_name)

	async def receive(self, text_data=None, bytes_data=None):
		data = json.loads(text_data)
		await self.channel_layer.group_send(
			self.group, {"type": "chat.message", "text": data["text"]}
		)

	async def chat_message(self, event):
		await self.send(text_data=json.dumps({"text": event["text"]}))
```

becomes the `ChatConsumer` in [The same events in a class](#the-same-events-in-a-class), routed from `urls.py` instead of `routing.py`. Removing the group in `disconnect()` is no longer needed: the `listen()` subscription ends with the connection. If the frontend talks to many topics, use the [multiplexed endpoint](#one-socket-many-topics-with-authorization-and-presence) instead of one consumer per topic.

### Recommended steps

1. Install django-asgi-realtime and set up option A or B. Check that everything still works: Channels handles every route.
2. Configure `PUBSUB`. If you already use Redis for `CHANNEL_LAYERS`, use `RedisPubSub` with the same server: they do not step on each other, because they use different prefixes.
3. Migrate one consumer and move its route to `urls.py`. Once it resolves in `urls.py`, the route no longer reaches Channels.
4. Migrate server-side sends (`group_send` to `apublish`). During the transition, if the same event must reach consumers on both sides, publish to both systems.
5. Replace `WebsocketCommunicator` with `WebsocketTestClient` in that consumer's tests.
6. When there are no routes left in Channels, remove `websocket_fallback` (or the `ProtocolTypeRouter`) and the dependencies.

### Differences to keep in mind

- **Middleware.** The project's entire `MIDDLEWARE` runs during the handshake and on disconnect. A middleware that assumes HTTP may need to check `hasattr(request, "websocket")`.
- **Synchronous middleware.** Every middleware around WebSockets must be async-capable (`MiddlewareMixin`, or `sync_and_async_middleware`). A sync-only one would hold a thread for the whole connection, so the handler refuses to start and names it. Convert it, or leave it out of WebSockets with `REALTIME["MIDDLEWARE"]`.
- **Origin.** `AllowedHostsOriginValidator` only compares the Origin's host with `ALLOWED_HOSTS`; django-asgi-realtime also checks the scheme, like Django's CSRF (see [Origin behind proxies](#one-process-per-core-load-balanced-by-nginx)).
- **Database connections.** Channels runs `close_old_connections()` on every message from the client. Here each shared thread does it before running code, at most every `DATABASE_CHECK_INTERVAL` seconds (60) and after any database error. See [Database connections](#database-connections).
- **Lost messages.** Channels silently drops whatever does not fit in the layer (`capacity`). Here a slow subscriber gets a 1013 close, and the client can recover what it missed with `since` if the backend keeps history. The `subscription_overflowed` signal tells you when it happens.
- **Limits.** A frame larger than `MAX_MESSAGE_SIZE` (1 MiB) closes the connection with 1009, and a view that stops reading for `BACKPRESSURE_TIMEOUT` closes it with 1013. Raise them, globally or [per view](#settings), if a consumer receives bigger frames or takes long to process each one.

## Development

```sh
uv sync
uv run ruff check . && uv run ruff format --check .
uv run pytest -m "not servers"          # fast, no external services
docker compose up -d                    # Redis and PostgreSQL 17, 18 and 19
REDIS_URL=redis://localhost:6379/0 \
POSTGRES_URLS=postgresql://realtime:realtime@localhost:5417/realtime,postgresql://realtime:realtime@localhost:5418/realtime,postgresql://realtime:realtime@localhost:5419/realtime \
uv run pytest                           # everything: backends and real servers
```

The JavaScript client test needs Node.js 22 or later.

To release a version, update `version` in `pyproject.toml` and `__version__` in `src/django_asgi_realtime/__init__.py`, add its section to `CHANGELOG.md` and push a tag:

```sh
git tag v1.2.0
git push origin v1.2.0
```

GitHub Actions runs the tests, checks that the tag matches the version and has a changelog section, publishes to PyPI and creates the GitHub release with those notes.

## Contributing

Contributions are welcome! Please see the [contribution guidelines](https://git.andros.dev/andros/contribute) for instructions on how to submit issues or pull requests.

## License

BSD-3-Clause. See [LICENSE](https://github.com/tanrax/django-asgi-realtime/blob/main/LICENSE).
