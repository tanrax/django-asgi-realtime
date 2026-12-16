"""Phase 4: the pub/sub contract, run against every configured backend."""

import asyncio
import uuid
from collections.abc import AsyncIterator
from typing import Any

import pytest
from django.utils.module_loading import import_string

from backends import (
	MEMORY,
	REDIS,
	REDIS_URL,
	backend_params,
	delete_history,
	isolate,
)
from django_asgi_realtime.pubsub import (
	BasePubSub,
	InvalidMessageId,
	Message,
	Recovery,
	Subscription,
	SubscriptionOverflow,
)


@pytest.fixture(params=backend_params())
async def backend(request) -> AsyncIterator[BasePubSub]:
	config = isolate(request.param)
	instance: BasePubSub = import_string(config["BACKEND"])("test", config)
	yield instance
	await instance.aclose()


@pytest.fixture
def topic() -> str:
	return f"room:{uuid.uuid4().hex[:8]}"


async def next_message(subscription: Subscription, timeout: float = 3.0) -> Message:
	return await asyncio.wait_for(anext(subscription), timeout)


def needs_history(backend: BasePubSub) -> None:
	if not backend.supports_history:
		pytest.skip(f"{type(backend).__name__} without history")


async def publish_all(backend: BasePubSub, topic: str, *items: Any) -> list[str]:
	return [await backend.apublish(topic, item) for item in items]


def create(config: dict[str, Any]) -> BasePubSub:
	config = isolate(config)
	return import_string(config["BACKEND"])("test", config)


async def test_subscriber_receives_published_message(backend, topic):
	# Given
	async with backend.subscribe(topic) as subscription:
		# When
		await backend.apublish(topic, {"text": "hello", "n": 1})
		message = await next_message(subscription)

	# Then
	assert message.topic == topic
	assert message.data == {"text": "hello", "n": 1}


async def test_messages_only_reach_their_topic(backend, topic):
	# Given
	async with backend.subscribe(topic) as subscription:
		# When
		await backend.apublish(f"{topic}-other", "not for you")
		await backend.apublish(topic, "for you")
		message = await next_message(subscription)

	# Then
	assert message.data == "for you"


async def test_every_subscriber_gets_a_copy(backend, topic):
	# Given
	async with backend.subscribe(topic) as first, backend.subscribe(topic) as second:
		# When
		await backend.apublish(topic, "broadcast")
		received = [await next_message(first), await next_message(second)]

	# Then
	assert [m.data for m in received] == ["broadcast", "broadcast"]


async def test_order_is_preserved(backend, topic):
	# Given
	async with backend.subscribe(topic) as subscription:
		# When
		for n in range(20):
			await backend.apublish(topic, n)
		received = [(await next_message(subscription)).data for _ in range(20)]

	# Then
	assert received == list(range(20))


async def test_concurrent_publishes_are_all_delivered(backend, topic):
	# Given
	async with backend.subscribe(topic) as subscription:
		# When
		await asyncio.gather(*(backend.apublish(topic, n) for n in range(50)))
		received = {(await next_message(subscription)).data for _ in range(50)}

	# Then
	assert received == set(range(50))


async def test_messages_larger_than_8000_bytes_are_delivered(backend, topic):
	# Given
	big = "x" * 20_000
	async with backend.subscribe(topic) as subscription:
		# When
		await backend.apublish(topic, {"big": big})
		await backend.apublish(topic, "small after big")
		received = [await next_message(subscription), await next_message(subscription)]

	# Then
	assert received[0].data == {"big": big}
	assert received[1].data == "small after big"


async def test_leaving_the_context_unsubscribes(backend, topic):
	# Given
	async with backend.subscribe(topic):
		assert topic in backend.topics

	# When
	topics = backend.topics

	# Then
	assert topic not in topics


async def test_iterating_without_entering_the_context_fails(backend, topic):
	# Given
	subscription = backend.subscribe(topic)

	# When / Then
	with pytest.raises(RuntimeError):
		aiter(subscription)


async def test_slow_subscriber_overflows_instead_of_blocking(backend, topic):
	# Given
	async with backend.subscribe(topic, queue_size=2) as subscription:
		# When
		for n in range(5):
			await backend.apublish(topic, n)
		await asyncio.sleep(0.3)  # let the network backends deliver
		first = [(await next_message(subscription)).data for _ in range(2)]

		# Then
		assert first == [0, 1]
		with pytest.raises(SubscriptionOverflow):
			await next_message(subscription)


async def test_history_replays_messages_after_an_id(backend, topic):
	# Given
	if not backend.supports_history:
		pytest.skip(f"{type(backend).__name__} without history")
	first_id = await backend.apublish(topic, "seen")
	await backend.apublish(topic, "missed 1")
	await backend.apublish(topic, "missed 2")

	# When
	history = await backend.ahistory(topic, since=first_id)

	# Then
	assert [m.data for m in history] == ["missed 1", "missed 2"]
	assert all(m.id for m in history)


async def test_live_and_replayed_messages_share_ids(backend, topic):
	# Given
	if not backend.supports_history:
		pytest.skip(f"{type(backend).__name__} without history")
	async with backend.subscribe(topic) as subscription:
		before = await backend.apublish(topic, "before")
		await backend.apublish(topic, "after")
		await next_message(subscription)
		live = await next_message(subscription)

	# When
	replayed = await backend.ahistory(topic, since=before)

	# Then
	assert [m.id for m in replayed] == [live.id]


# Recovery: arecover() and alast_id().


async def test_recover_returns_every_message_after_an_id(backend, topic):
	# Given
	needs_history(backend)
	seen, *_ = await publish_all(backend, topic, "seen", "missed 1", "missed 2")

	# When
	recovery = await backend.arecover(topic, since=seen)

	# Then
	assert recovery.complete is True
	assert [m.data for m in recovery.messages] == ["missed 1", "missed 2"]


async def test_recover_from_the_newest_message_is_complete_and_empty(backend, topic):
	# Given
	needs_history(backend)
	*_, newest = await publish_all(backend, topic, "one", "two")

	# When
	recovery = await backend.arecover(topic, since=newest)

	# Then
	assert recovery == Recovery([], complete=True)


@pytest.mark.parametrize(
	"missed, complete",
	[
		pytest.param(2, True, id="below-the-limit"),
		pytest.param(3, True, id="at-the-limit"),
		pytest.param(4, False, id="above-the-limit"),
	],
)
async def test_recover_never_replays_part_of_what_was_missed(
	backend, topic, missed, complete
):
	# Given: the limit is 3 and the client missed ``missed`` messages.
	needs_history(backend)
	seen = await backend.apublish(topic, "seen")
	await publish_all(backend, topic, *range(missed))

	# When
	recovery = await backend.arecover(topic, since=seen, limit=3)

	# Then: everything, or nothing and complete=False (never a silent gap).
	assert recovery.complete is complete
	assert [m.data for m in recovery.messages] == (
		list(range(missed)) if complete else []
	)


async def test_recover_only_returns_messages_of_its_topic(backend, topic):
	# Given
	needs_history(backend)
	seen = await backend.apublish(topic, "seen")
	await backend.apublish(f"{topic}-other", "elsewhere")
	await backend.apublish(topic, "mine")

	# When
	recovery = await backend.arecover(topic, since=seen)

	# Then
	assert recovery.complete is True
	assert [m.data for m in recovery.messages] == ["mine"]


@pytest.mark.parametrize(
	"earlier",
	[
		pytest.param([], id="topic-without-messages"),
		pytest.param(["old 1", "old 2"], id="topic-with-messages"),
	],
)
async def test_last_id_recovers_what_is_published_afterwards(backend, topic, earlier):
	# Given: a page loads its data right after reading the last id.
	needs_history(backend)
	await publish_all(backend, topic, *earlier)
	since = await backend.alast_id(topic)

	# When: messages arrive before the page subscribes.
	await publish_all(backend, topic, "after render 1", "after render 2")
	recovery = await backend.arecover(topic, since=since)

	# Then
	assert recovery.complete is True
	assert [m.data for m in recovery.messages] == ["after render 1", "after render 2"]


async def test_last_id_with_nothing_published_afterwards(backend, topic):
	# Given
	needs_history(backend)
	since = await backend.alast_id(topic)

	# When
	recovery = await backend.arecover(topic, since=since)

	# Then
	assert recovery == Recovery([], complete=True)


async def test_recover_detects_messages_deleted_by_retention(backend, topic):
	# Given: the client saw "seen"; retention then deleted "missed 1" too.
	needs_history(backend)
	seen, lost, _ = await publish_all(backend, topic, "seen", "missed 1", "missed 2")
	await delete_history(backend, up_to=lost)

	# When
	recovery = await backend.arecover(topic, since=seen)

	# Then
	assert recovery == Recovery([], complete=False)


async def test_recover_ignores_retention_of_older_messages(backend, topic):
	# Given: retention deleted only what the client had already seen.
	needs_history(backend)
	old, seen, _ = await publish_all(backend, topic, "old", "seen", "missed")
	await delete_history(backend, up_to=old)

	# When
	recovery = await backend.arecover(topic, since=seen)

	# Then
	assert recovery.complete is True
	assert [m.data for m in recovery.messages] == ["missed"]


@pytest.mark.parametrize(
	"since",
	[
		pytest.param("", id="empty"),
		pytest.param("abc", id="letters"),
		pytest.param("-1", id="negative"),
		pytest.param("1.5", id="decimal"),
		pytest.param("1e3", id="exponent"),
		pytest.param("1 OR 1=1", id="sql"),
		pytest.param("9" * 40, id="too-big"),
		pytest.param(17, id="not-a-string"),
	],
)
async def test_malformed_ids_are_refused(backend, topic, since):
	# Given
	needs_history(backend)
	await backend.apublish(topic, "data")

	# When / Then
	with pytest.raises(InvalidMessageId):
		await backend.ahistory(topic, since=since)
	with pytest.raises(InvalidMessageId):
		await backend.arecover(topic, since=since)


async def test_without_history_nothing_can_be_recovered(backend, topic):
	# Given
	if backend.supports_history:
		pytest.skip(f"{type(backend).__name__} keeps history")
	await backend.apublish(topic, "data")

	# When
	since = await backend.alast_id(topic)
	recovery = await backend.arecover(topic, since="1")

	# Then
	assert since is None
	assert recovery == Recovery([], complete=False)


@pytest.mark.parametrize(
	"since, complete, recovered",
	[
		pytest.param("1", False, [], id="oldest-message-evicted"),
		pytest.param("2", True, ["three", "four"], id="nothing-evicted-after-since"),
	],
)
async def test_memory_history_size_limits_recovery(topic, since, complete, recovered):
	# Given: HISTORY_SIZE 2 keeps "three" and "four" and forgets the rest.
	backend = create({"BACKEND": MEMORY, "OPTIONS": {"HISTORY_SIZE": 2}})
	await publish_all(backend, topic, "one", "two", "three", "four")

	# When
	recovery = await backend.arecover(topic, since=since)

	# Then
	assert recovery.complete is complete
	assert [m.data for m in recovery.messages] == recovered


async def test_memory_history_size_zero_never_claims_a_complete_recovery(topic):
	# Given
	backend = create({"BACKEND": MEMORY, "OPTIONS": {"HISTORY_SIZE": 0}})
	since = await backend.alast_id(topic)
	await backend.apublish(topic, "not kept")

	# When
	recovery = await backend.arecover(topic, since=since)

	# Then
	assert recovery == Recovery([], complete=False)


async def expire_soon(backend: BasePubSub, topic: str) -> None:
	"""Publish with HISTORY_TTL = 1 s; return once Redis expired the stream."""
	stream = backend._stream(topic)  # type: ignore[attr-defined]
	async with asyncio.timeout(5):
		while await backend._redis.exists(stream):  # type: ignore[attr-defined]
			await asyncio.sleep(0.05)


redis_with_short_ttl = {
	"BACKEND": REDIS,
	"LOCATION": REDIS_URL,
	"OPTIONS": {"HISTORY_SIZE": 100, "HISTORY_TTL": 1},
}


@pytest.mark.redis
@pytest.mark.skipif(not REDIS_URL, reason="REDIS_URL is not set")
@pytest.mark.parametrize(
	"published_after_expiry",
	[
		pytest.param([], id="stream-gone"),
		pytest.param(["new"], id="stream-started-again"),
	],
)
async def test_redis_detects_messages_lost_when_the_stream_expired(
	topic, published_after_expiry
):
	# Given: the client saw "seen", missed "missed", and the stream expired.
	backend = create(redis_with_short_ttl)
	try:
		seen, _ = await publish_all(backend, topic, "seen", "missed")
		await expire_soon(backend, topic)
		await publish_all(backend, topic, *published_after_expiry)

		# When
		recovery = await backend.arecover(topic, since=seen)
	finally:
		await backend.aclose()

	# Then
	assert recovery == Recovery([], complete=False)


@pytest.mark.redis
@pytest.mark.skipif(not REDIS_URL, reason="REDIS_URL is not set")
async def test_redis_new_stream_within_the_ttl_window_is_complete(topic):
	# Given: no stream when the page loaded, then the first messages.
	backend = create(redis_with_short_ttl)
	try:
		since = await backend.alast_id(topic)
		await publish_all(backend, topic, "first", "second")

		# When
		recovery = await backend.arecover(topic, since=since)
	finally:
		await backend.aclose()

	# Then
	assert recovery.complete is True
	assert [m.data for m in recovery.messages] == ["first", "second"]


@pytest.mark.redis
@pytest.mark.skipif(not REDIS_URL, reason="REDIS_URL is not set")
async def test_redis_rejects_integer_ids(topic):
	# Given: ids from another backend are not Redis stream ids.
	backend = create(redis_with_short_ttl)
	try:
		# When / Then
		with pytest.raises(InvalidMessageId):
			await backend.arecover(topic, since="17")
	finally:
		await backend.aclose()


@pytest.mark.parametrize(
	"topic",
	[
		pytest.param("", id="empty"),
		pytest.param("x" * 256, id="too-long"),
		pytest.param(42, id="not-a-string"),
	],
)
async def test_invalid_topics_are_refused(topic: Any):
	# Given
	backend = import_string("django_asgi_realtime.pubsub.backends.memory.MemoryPubSub")(
		"t", {}
	)

	# When / Then
	with pytest.raises(ValueError):
		await backend.apublish(topic, "data")
