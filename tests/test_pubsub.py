"""Phase 4: the pub/sub contract, run against every configured backend."""

import asyncio
import uuid
from collections.abc import AsyncIterator
from typing import Any

import pytest
from django.utils.module_loading import import_string

from backends import backend_params, isolate
from django_asgi_realtime.pubsub import (
	BasePubSub,
	Message,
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
