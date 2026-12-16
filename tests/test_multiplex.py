"""Phase 5: the multiplexed endpoint (subscribe, publish, recovery, errors)."""

import asyncio

import pytest
from django.conf import settings
from django.contrib.auth import get_user_model
from django.test import AsyncClient, override_settings

from django_asgi_realtime.pubsub import alast_id, apublish, pubsubs
from mux import Mux
from wsdriver import Closed, WebSocketSession

pytestmark = pytest.mark.django_db(transaction=True)


async def test_subscribe_then_receive_server_messages(app):
	# Given
	async with WebSocketSession(app, "/realtime/") as ws:
		mux = Mux(ws)
		reply = await mux.call("subscribe", topic="counter:1")

		# When
		message_id = await apublish("counter:1", {"value": 10})
		message = await mux.next("message")

	# Then
	assert reply["status"] == "ok"
	assert message == {
		"op": "message",
		"topic": "counter:1",
		"id": message_id,
		"data": {"value": 10},
	}


async def test_one_connection_receives_several_topics(app):
	# Given
	async with WebSocketSession(app, "/realtime/") as ws:
		mux = Mux(ws)
		await mux.call("subscribe", topic="counter:1")
		await mux.call("subscribe", topic="counter:2")

		# When
		await apublish("counter:1", "one")
		await apublish("counter:2", "two")
		received = {(await mux.next("message"))["topic"] for _ in range(2)}

	# Then
	assert received == {"counter:1", "counter:2"}


@pytest.mark.parametrize(
	"request_fields, reason",
	[
		pytest.param({"topic": "nope:1"}, "unknown topic", id="unknown-topic"),
		pytest.param(
			{"topic": "counter:abc"}, "unknown topic", id="converter-mismatch"
		),
		pytest.param({"topic": "counter:5000"}, "unauthorized", id="authorize-false"),
		pytest.param({"topic": "chat:private"}, "unauthorized", id="anonymous-private"),
		pytest.param({"topic": 42}, "invalid topic", id="topic-not-a-string"),
	],
)
async def test_subscribe_errors(app, request_fields, reason):
	# Given
	async with WebSocketSession(app, "/realtime/") as ws:
		# When
		reply = await Mux(ws).call("subscribe", **request_fields)

	# Then
	assert reply["status"] == "error"
	assert reply["response"] == {"reason": reason}


async def test_authorize_sees_the_session_user(app):
	# Given
	user = await get_user_model().objects.acreate_user("ada", password="x")
	client = AsyncClient()
	await client.aforce_login(user)
	cookie = f"{settings.SESSION_COOKIE_NAME}={client.cookies[settings.SESSION_COOKIE_NAME].value}"

	# When
	async with WebSocketSession(app, "/realtime/", headers=[("cookie", cookie)]) as ws:
		reply = await Mux(ws).call("subscribe", topic="chat:private")

	# Then
	assert reply["status"] == "ok"


async def test_subscribing_twice_is_an_error(app):
	# Given
	async with WebSocketSession(app, "/realtime/") as ws:
		mux = Mux(ws)
		await mux.call("subscribe", topic="counter:1")

		# When
		reply = await mux.call("subscribe", topic="counter:1")

	# Then
	assert reply["response"] == {"reason": "already subscribed"}


async def test_subscriptions_per_connection_are_limited(app):
	# Given
	with override_settings(REALTIME={"MAX_SUBSCRIPTIONS": 2}):
		async with WebSocketSession(app, "/realtime/") as ws:
			mux = Mux(ws)
			await mux.call("subscribe", topic="counter:1")
			await mux.call("subscribe", topic="counter:2")

			# When
			reply = await mux.call("subscribe", topic="counter:3")

	# Then
	assert reply["response"] == {"reason": "too many subscriptions"}


async def test_unsubscribe_stops_delivery(app):
	# Given
	async with WebSocketSession(app, "/realtime/") as ws:
		mux = Mux(ws)
		await mux.call("subscribe", topic="counter:1")
		await mux.call("subscribe", topic="counter:2")

		# When
		reply = await mux.call("unsubscribe", topic="counter:1")
		await apublish("counter:1", "ignored")
		await apublish("counter:2", "delivered")
		message = await mux.next("message")

	# Then
	assert reply["status"] == "ok"
	assert message["data"] == "delivered"
	assert "counter:1" not in pubsubs["default"].topics


async def test_publish_goes_through_the_topic_receive_hook(app):
	# Given
	async with (
		WebSocketSession(app, "/realtime/") as alice,
		WebSocketSession(app, "/realtime/") as bob,
	):
		alice_mux, bob_mux = Mux(alice), Mux(bob)
		await alice_mux.call("subscribe", topic="chat:lobby")
		await bob_mux.call("subscribe", topic="chat:lobby")

		# When
		reply = await alice_mux.call("publish", topic="chat:lobby", data={"text": "hi"})
		message = await bob_mux.next("message")

	# Then
	assert reply["status"] == "ok"
	assert reply["response"]["id"] == message["id"]
	assert message["data"] == {"user": "anonymous", "text": "hi"}


@pytest.mark.parametrize(
	"subscribe_first, topic, reason",
	[
		pytest.param(True, "counter:1", "forbidden", id="read-only-topic"),
		pytest.param(False, "chat:lobby", "not subscribed", id="not-subscribed"),
	],
)
async def test_publish_errors(app, subscribe_first, topic, reason):
	# Given
	async with WebSocketSession(app, "/realtime/") as ws:
		mux = Mux(ws)
		if subscribe_first:
			await mux.call("subscribe", topic=topic)

		# When
		reply = await mux.call("publish", topic=topic, data={"text": "x"})

	# Then
	assert reply["response"] == {"reason": reason}


async def test_ping_gets_a_reply(app):
	# Given
	async with WebSocketSession(app, "/realtime/") as ws:
		# When
		reply = await Mux(ws).call("ping")

	# Then
	assert reply["status"] == "ok"


@pytest.mark.parametrize(
	"frame, expected",
	[
		pytest.param("[1, 2]", {"reason": "invalid request"}, id="not-an-object"),
		pytest.param('{"ref": "1"}', {"reason": "invalid request"}, id="missing-op"),
		pytest.param(
			'{"op": "dance", "ref": "1"}', {"reason": "unknown op"}, id="unknown-op"
		),
	],
)
async def test_bad_requests_get_an_error_reply(app, frame, expected):
	# Given
	async with WebSocketSession(app, "/realtime/") as ws:
		# When
		await ws.send_text(frame)
		reply = await ws.receive_json()

	# Then
	assert reply["status"] == "error"
	assert reply["response"] == expected


@pytest.mark.parametrize(
	"send, code",
	[
		pytest.param(lambda ws: ws.send_text("{oops"), 1007, id="invalid-json"),
		pytest.param(lambda ws: ws.send_bytes(b"{}"), 1003, id="binary"),
	],
)
async def test_malformed_frames_close_the_connection(app, send, code):
	# Given
	async with WebSocketSession(app, "/realtime/") as ws:
		# When
		await send(ws)
		with pytest.raises(Closed) as closed:
			await ws.receive()

	# Then
	assert closed.value.code == code


async def test_reconnecting_client_recovers_missed_messages(app):
	# Given: the client saw message "seen" and then went away.
	seen_id = await apublish("counter:1", "seen")
	await apublish("counter:1", "missed 1")
	await apublish("counter:1", "missed 2")

	async with WebSocketSession(app, "/realtime/") as ws:
		mux = Mux(ws)

		# When
		reply = await mux.call("subscribe", topic="counter:1", since=seen_id)
		await apublish("counter:1", "live")
		data = [(await mux.next("message"))["data"] for _ in range(3)]

	# Then
	assert reply["response"] == {"recovered": 2, "complete": True}
	assert data == ["missed 1", "missed 2", "live"]


async def test_recovery_does_not_duplicate_messages(app):
	# Given: messages published between subscribing and reading history.
	backend = pubsubs["default"]
	seen_id = await apublish("counter:9", "seen")
	original = backend.ahistory

	async def slow_history(topic, since, limit=100):
		await backend.apublish(topic, "during subscribe")
		return await original(topic, since, limit)

	backend.ahistory = slow_history  # type: ignore[method-assign]
	try:
		async with WebSocketSession(app, "/realtime/") as ws:
			mux = Mux(ws)
			await mux.call("subscribe", topic="counter:9", since=seen_id)
			await apublish("counter:9", "after")

			# When
			data = [(await mux.next("message"))["data"] for _ in range(2)]
			await asyncio.sleep(0.05)
			leftovers = [f for f in mux._pending if f["op"] == "message"]
	finally:
		del backend.ahistory

	# Then
	assert data == ["during subscribe", "after"]
	assert leftovers == []


async def test_disconnect_releases_subscriptions(app):
	# Given
	async with WebSocketSession(app, "/realtime/") as ws:
		await Mux(ws).call("subscribe", topic="counter:3")

	# When
	topics = pubsubs["default"].topics

	# Then
	assert "counter:3" not in topics


async def test_subscribing_without_since_recovers_nothing(app):
	# Given
	await apublish("counter:1", "before")

	async with WebSocketSession(app, "/realtime/") as ws:
		# When
		reply = await Mux(ws).call("subscribe", topic="counter:1")

	# Then
	assert reply["response"] == {"recovered": None}


async def test_since_can_be_a_json_number(app):
	# Given
	seen_id = await apublish("counter:1", "seen")
	await apublish("counter:1", "missed")

	async with WebSocketSession(app, "/realtime/") as ws:
		mux = Mux(ws)

		# When
		reply = await mux.call("subscribe", topic="counter:1", since=int(seen_id))
		message = await mux.next("message")

	# Then
	assert reply["response"] == {"recovered": 1, "complete": True}
	assert message["data"] == "missed"


@pytest.mark.parametrize(
	"missed, complete, replayed",
	[
		pytest.param(3, True, ["missed 0", "missed 1", "missed 2"], id="at-the-limit"),
		pytest.param(4, False, [], id="above-the-limit"),
	],
)
async def test_recovery_beyond_history_limit_asks_the_client_to_reload(
	app, missed, complete, replayed
):
	# Given: HISTORY_LIMIT is 3 and the client missed ``missed`` messages.
	seen_id = await apublish("counter:1", "seen")
	for index in range(missed):
		await apublish("counter:1", f"missed {index}")

	with override_settings(REALTIME={"HISTORY_LIMIT": 3}):
		async with WebSocketSession(app, "/realtime/") as ws:
			mux = Mux(ws)

			# When
			reply = await mux.call("subscribe", topic="counter:1", since=seen_id)
			await apublish("counter:1", "live")
			frames = [
				(await mux.next("message"))["data"] for _ in range(len(replayed) + 1)
			]

	# Then: all of them, or none and complete=False; live messages go on.
	assert reply["response"] == {"recovered": len(replayed), "complete": complete}
	assert frames == [*replayed, "live"]


async def test_recovery_after_the_history_was_trimmed_is_incomplete(app):
	# Given: the backend keeps 2 messages per topic and the client missed 3.
	config = {
		"default": {
			"BACKEND": "django_asgi_realtime.pubsub.backends.memory.MemoryPubSub",
			"OPTIONS": {"HISTORY_SIZE": 2},
		}
	}
	with override_settings(PUBSUB=config):
		seen_id = await apublish("counter:1", "seen")
		for index in range(3):
			await apublish("counter:1", f"missed {index}")

		async with WebSocketSession(app, "/realtime/") as ws:
			mux = Mux(ws)

			# When
			reply = await mux.call("subscribe", topic="counter:1", since=seen_id)
			await apublish("counter:1", "live")
			message = await mux.next("message")

	# Then
	assert reply["response"] == {"recovered": 0, "complete": False}
	assert message["data"] == "live"


async def test_topic_without_history_reports_that_messages_may_be_lost(app):
	# Given: a client that saw a message asks to recover on a live-only topic.
	async with WebSocketSession(app, "/realtime/") as ws:
		# When
		reply = await Mux(ws).call("subscribe", topic="feed:1", since="1")

	# Then
	assert reply["status"] == "ok"
	assert reply["response"] == {"recovered": None, "complete": False}


@pytest.mark.parametrize(
	"earlier",
	[
		pytest.param([], id="topic-without-messages"),
		pytest.param(["old"], id="topic-with-messages"),
	],
)
async def test_last_id_covers_messages_published_before_subscribing(app, earlier):
	# Given: the view reads the last id, then renders; messages arrive before
	# the page's script subscribes.
	for data in earlier:
		await apublish("counter:7", data)
	since = await alast_id("counter:7")
	await apublish("counter:7", "after render")

	async with WebSocketSession(app, "/realtime/") as ws:
		mux = Mux(ws)

		# When
		reply = await mux.call("subscribe", topic="counter:7", since=since)
		message = await mux.next("message")

	# Then
	assert reply["response"] == {"recovered": 1, "complete": True}
	assert message["data"] == "after render"


@pytest.mark.parametrize(
	"since",
	[
		pytest.param("abc", id="letters"),
		pytest.param("", id="empty-string"),
		pytest.param("-1", id="negative"),
		pytest.param(1.5, id="float"),
		pytest.param(True, id="boolean"),
		pytest.param([1], id="list"),
		pytest.param({"id": 1}, id="object"),
	],
)
async def test_malformed_since_is_refused(app, since):
	# Given
	async with WebSocketSession(app, "/realtime/") as ws:
		mux = Mux(ws)

		# When
		reply = await mux.call("subscribe", topic="counter:1", since=since)
		retry = await mux.call("subscribe", topic="counter:1")

	# Then: the bad request leaves no subscription behind.
	assert reply["status"] == "error"
	assert reply["response"] == {"reason": "invalid since"}
	assert retry["status"] == "ok"
	assert "counter:1" not in pubsubs["default"].topics
