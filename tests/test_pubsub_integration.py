"""Phase 4: settings, sync publishing, transactions and backend specifics."""

import asyncio
import contextlib
import threading
import uuid
from datetime import timedelta

import pytest
from asgiref.sync import ThreadSensitiveContext, sync_to_async
from django.core.exceptions import ImproperlyConfigured
from django.db import transaction
from django.test import override_settings
from django.utils import timezone
from django.utils.module_loading import import_string

from backends import (
	DATABASE,
	POSTGRES,
	POSTGRES_URLS,
	REDIS,
	REDIS_URL,
	SQLITE,
	isolate,
)
from django_asgi_realtime.models import PubSubMessage
from django_asgi_realtime.pubsub import (
	alast_id,
	apublish,
	last_id,
	publish,
	publish_on_commit,
	pubsubs,
)
from wsdriver import WebSocketSession


async def test_handler_returns_one_instance_per_alias_and_loop():
	# Given
	first = pubsubs["default"]

	# When
	second = pubsubs["default"]

	# Then
	assert first is second


async def test_handler_uses_the_configured_backend():
	# Given
	config = {"default": {"BACKEND": DATABASE, "OPTIONS": {"POLL_INTERVAL": 1}}}

	# When
	with override_settings(PUBSUB=config):
		backend = pubsubs["default"]

	# Then
	assert type(backend).__name__ == "DatabasePubSub"


async def test_publish_from_a_sync_view_reaches_async_subscribers():
	# Given
	async with pubsubs["default"].subscribe("sync") as subscription:
		# When
		await sync_to_async(publish)("sync", {"from": "sync code"})
		message = await asyncio.wait_for(anext(subscription), 1)

	# Then
	assert message.data == {"from": "sync code"}


async def test_publish_refuses_to_run_inside_the_event_loop():
	# Given / When / Then
	with pytest.raises(RuntimeError, match="apublish"):
		publish("t", "data")


async def test_last_id_from_sync_code_matches_the_async_one():
	# Given
	await apublish("page", "rendered")

	# When
	from_sync = await sync_to_async(last_id)("page")
	from_async = await alast_id("page")

	# Then
	assert from_sync == from_async is not None


async def test_last_id_refuses_to_run_inside_the_event_loop():
	# Given / When / Then
	with pytest.raises(RuntimeError, match="alast_id"):
		last_id("page")


@pytest.mark.django_db(transaction=True, reset_sequences=True)
async def test_database_retention_keeps_the_newest_message():
	# Given: a quiet site; its only message is older than RETENTION.
	backend = import_string(DATABASE)("t", {"OPTIONS": {"RETENTION": 60}})
	old_id = await backend.apublish("news", "old")
	since = await backend.alast_id("news")
	await PubSubMessage.objects.aupdate(created_at=timezone.now() - timedelta(hours=1))

	# When
	await backend._trim()
	await backend.apublish("news", "new")
	recovery = await backend.arecover("news", since=since)
	await backend.aclose()

	# Then: kept, so recovery can tell nothing after it was trimmed.
	assert since == old_id
	assert recovery.complete is True
	assert [m.data for m in recovery.messages] == ["new"]


@pytest.mark.django_db(transaction=True, reset_sequences=True)
async def test_database_retention_still_trims_older_messages():
	# Given
	backend = import_string(DATABASE)("t", {"OPTIONS": {"RETENTION": 60}})
	first = await backend.apublish("news", "first")
	await backend.apublish("news", "second")
	newest = await backend.apublish("news", "third")
	await PubSubMessage.objects.aupdate(created_at=timezone.now() - timedelta(hours=1))

	# When
	await backend._trim()
	remaining = [
		str(pk) async for pk in PubSubMessage.objects.values_list("pk", flat=True)
	]
	recovery = await backend.arecover("news", since=first)
	await backend.aclose()

	# Then
	assert remaining == [newest]
	assert recovery.complete is False


@pytest.mark.django_db(transaction=True)
async def test_publish_on_commit_waits_for_the_commit():
	# Given
	seen_before_commit: list[bool] = []
	async with pubsubs["default"].subscribe("orders") as subscription:

		def create_order() -> None:
			with transaction.atomic():
				publish_on_commit("orders", {"id": 1})
				seen_before_commit.append(not subscription._queue.empty())

		# When
		await sync_to_async(create_order)()
		message = await asyncio.wait_for(anext(subscription), 1)

	# Then
	assert seen_before_commit == [False]
	assert message.data == {"id": 1}


@pytest.mark.django_db(transaction=True)
async def test_publish_on_commit_drops_messages_on_rollback():
	# Given
	async with pubsubs["default"].subscribe("orders") as subscription:

		def failed_order() -> None:
			with contextlib.suppress(ValueError), transaction.atomic():
				publish_on_commit("orders", {"id": 2})
				raise ValueError("rollback")

		# When
		await sync_to_async(failed_order)()
		await asyncio.sleep(0.1)

	# Then
	assert subscription._queue.empty()


@pytest.mark.django_db(transaction=True)
async def test_database_poller_survives_the_connection_that_started_it():
	# Given: the first subscriber runs inside a websocket's ThreadSensitiveContext.
	config = {"default": {"BACKEND": DATABASE, "OPTIONS": {"POLL_INTERVAL": 0.01}}}
	with override_settings(PUBSUB=config):
		backend = pubsubs["default"]
		async with ThreadSensitiveContext():
			short_lived = backend.subscribe("t")
			await short_lived.__aenter__()
		async with backend.subscribe("t") as subscription:
			await short_lived.__aexit__(None, None, None)

			# When: that context (and its executor) is gone.
			await apublish("t", "still delivered")
			message = await asyncio.wait_for(anext(subscription), 2)
		await backend.aclose()

	# Then
	assert message.data == "still delivered"


@pytest.mark.redis
@pytest.mark.skipif(not REDIS_URL, reason="REDIS_URL is not set")
async def test_publish_from_a_plain_thread_uses_a_short_lived_backend():
	# Given: a management command or a worker thread, with no event loop.
	config = isolate({"BACKEND": REDIS, "LOCATION": REDIS_URL})
	with override_settings(PUBSUB={"default": config}):
		async with pubsubs["default"].subscribe("jobs") as subscription:
			# When
			thread = threading.Thread(target=publish, args=("jobs", "done"))
			thread.start()
			await asyncio.to_thread(thread.join)
			message = await asyncio.wait_for(anext(subscription), 2)
		await pubsubs.aclose_all()

	# Then
	assert message.data == "done"


@pytest.fixture(
	params=[pytest.param(url, id=url.rsplit(":", 1)[1]) for url in POSTGRES_URLS]
)
def postgres_url(request) -> str:
	return request.param


@pytest.mark.postgres
async def test_postgres_batches_notifications(postgres_url):
	# Given
	config = isolate({"BACKEND": POSTGRES, "LOCATION": postgres_url})
	backend = import_string(POSTGRES)("test", config)
	topic = f"batch:{uuid.uuid4().hex[:6]}"
	async with backend.subscribe(topic) as subscription:
		# When
		await asyncio.gather(*(backend.apublish(topic, n) for n in range(200)))
		received = [(await anext(subscription)).data for _ in range(200)]
	await backend.aclose()

	# Then
	assert sorted(received) == list(range(200))
	assert backend.stats["transactions"] < 10
	assert backend.stats["notifications"] < 20


@pytest.mark.postgres
async def test_postgres_inline_mode_stores_only_big_messages(postgres_url):
	# Given
	config = isolate({"BACKEND": POSTGRES, "LOCATION": postgres_url})
	backend = import_string(POSTGRES)("test", config)
	topic = f"mixed:{uuid.uuid4().hex[:6]}"
	async with backend.subscribe(topic) as subscription:
		# When
		await asyncio.gather(
			backend.apublish(topic, "small"),
			backend.apublish(topic, "x" * 9000),
			backend.apublish(topic, "small again"),
		)
		received = [(await anext(subscription)).data for _ in range(3)]
	await backend.aclose()

	# Then
	assert received == ["small", "x" * 9000, "small again"]
	assert backend.stats["stored"] == 1


async def test_chat_room_broadcasts_to_every_member(app):
	# Given
	async with WebSocketSession(app, "/ws/room/lobby/") as alice:
		async with WebSocketSession(app, "/ws/room/lobby/") as bob:
			await asyncio.sleep(0.01)  # both subscriptions are active

			# When
			await alice.send_json({"text": "hi bob"})
			received = [await alice.receive_json(), await bob.receive_json()]

	# Then
	assert received == [{"text": "hi bob"}, {"text": "hi bob"}]


async def test_sqlite_delivers_across_independent_instances(tmp_path):
	# Given: two backends on the same file, like two worker processes.
	config = {"BACKEND": SQLITE, "LOCATION": str(tmp_path / "shared.sqlite3")}
	publisher = import_string(SQLITE)("a", config)
	subscriber = import_string(SQLITE)("b", config)
	async with subscriber.subscribe("jobs") as subscription:
		# When
		await asyncio.gather(*(publisher.apublish("jobs", n) for n in range(100)))
		received = [
			(await asyncio.wait_for(anext(subscription), 2)).data for _ in range(100)
		]
	await publisher.aclose()
	await subscriber.aclose()

	# Then
	assert received == list(range(100))


async def test_sqlite_new_subscribers_do_not_get_old_messages(tmp_path):
	# Given
	backend = import_string(SQLITE)("a", {"LOCATION": str(tmp_path / "pubsub.sqlite3")})
	async with backend.subscribe("t") as first:
		await backend.apublish("t", "old")
		await anext(first)
	await backend.apublish("t", "published while nobody listens")

	# When
	async with backend.subscribe("t") as second:
		await backend.apublish("t", "new")
		message = await asyncio.wait_for(anext(second), 2)
	await backend.aclose()

	# Then
	assert message.data == "new"


@pytest.mark.postgres
async def test_postgres_without_table_asks_for_the_migration(postgres_url):
	# Given: a table nobody created, and CREATE_TABLE off (Django-managed DB).
	config = isolate(
		{
			"BACKEND": POSTGRES,
			"LOCATION": postgres_url,
			"OPTIONS": {
				"TABLE": f"missing_{uuid.uuid4().hex[:8]}",
				"CREATE_TABLE": False,
			},
		}
	)
	backend = import_string(POSTGRES)("test", config)

	# When / Then
	with pytest.raises(ImproperlyConfigured, match="migrate django_asgi_realtime"):
		await backend.apublish("t", "x")
	await backend.aclose()


async def test_a_broadcast_is_encoded_once_per_process(monkeypatch):
	# Given: many subscribers in one process.
	from django_asgi_realtime.pubsub import base

	calls = []
	original = base.encode
	monkeypatch.setattr(
		base, "encode", lambda data: calls.append(data) or original(data)
	)
	backend = import_string("django_asgi_realtime.pubsub.backends.memory.MemoryPubSub")(
		"t", {}
	)
	async with contextlib.AsyncExitStack() as stack:
		subscriptions = [
			await stack.enter_async_context(backend.subscribe("room"))
			for _ in range(50)
		]

		# When
		await backend.apublish("room", {"text": "hi"})
		messages = [await anext(subscription) for subscription in subscriptions]
		frames = {id(message.frame) for message in messages}

	# Then
	assert len(calls) == 1  # apublish encodes; delivery reuses the payload
	assert len({id(message) for message in messages}) == 1
	assert len(frames) == 1
