"""Signals and counters for monitoring connections."""

import asyncio
import contextlib
from collections.abc import Iterator
from typing import Any

import pytest
from django.dispatch import Signal
from django.test import override_settings

from backends import MEMORY
from django_asgi_realtime.pubsub import SubscriptionOverflow
from django_asgi_realtime.pubsub.backends.memory import MemoryPubSub
from django_asgi_realtime.signals import (
	subscription_overflowed,
	websocket_connected,
	websocket_disconnected,
	websocket_limit_exceeded,
)
from django_asgi_realtime.stats import get_stats
from wsdriver import Closed, WebSocketSession


@contextlib.contextmanager
def received(signal: Signal) -> Iterator[list[dict[str, Any]]]:
	"""Record the keyword arguments of every send of ``signal``."""
	calls: list[dict[str, Any]] = []

	async def receiver(sender: Any, **kwargs: Any) -> None:
		calls.append({"sender": sender, **kwargs})

	signal.connect(receiver, weak=False)
	try:
		yield calls
	finally:
		signal.disconnect(receiver)


def deltas(before: dict[str, Any], after: dict[str, Any]) -> dict[str, int]:
	return {
		key: after[key] - before[key]
		for key in before
		if isinstance(before[key], int) and after[key] != before[key]
	}


async def test_connected_and_disconnected_are_sent_with_the_request(app):
	# Given
	with received(websocket_connected) as connected:
		with received(websocket_disconnected) as disconnected:
			# When
			async with WebSocketSession(app, "/ws/echo/") as ws:
				await ws.send_text("hi")
				await ws.receive()
				await ws.close(code=4000)

	# Then
	assert [call["request"].path for call in connected] == ["/ws/echo/"]
	assert [call["code"] for call in disconnected] == [4000]
	assert disconnected[0]["duration"] >= 0
	assert disconnected[0]["websocket"] is connected[0]["websocket"]


async def test_rejected_handshakes_are_not_reported_as_connections(app):
	# Given
	with received(websocket_connected) as connected:
		with received(websocket_disconnected) as disconnected:
			# When
			with contextlib.suppress(Exception):
				async with WebSocketSession(app, "/ws/refuse/"):
					pass

	# Then
	assert connected == disconnected == []


@pytest.mark.parametrize(
	"settings, payload, limit, code",
	[
		pytest.param(
			{"MAX_MESSAGE_SIZE": 4}, "too long", "message_size", 1009, id="size"
		),
		pytest.param(
			{"MESSAGE_RATE": 0.1, "MESSAGE_BURST": 1},
			"x",
			"message_rate",
			1008,
			id="rate",
		),
	],
)
async def test_limit_exceeded_reports_which_limit(app, settings, payload, limit, code):
	# Given
	before = get_stats()
	with (
		override_settings(REALTIME=settings),
		received(websocket_limit_exceeded) as calls,
	):
		async with WebSocketSession(app, "/ws/echo/") as ws:
			# When
			with contextlib.suppress(Closed):
				for _ in range(2):
					await ws.send_text(payload)
					await ws.receive()

	# Then
	assert [(call["limit"], call["code"]) for call in calls] == [(limit, code)]
	assert get_stats()["limits_exceeded"].get(limit, 0) == (
		before["limits_exceeded"].get(limit, 0) + 1
	)


async def test_a_failing_receiver_does_not_break_the_connection(app):
	# Given
	async def broken(sender: Any, **kwargs: Any) -> None:
		raise RuntimeError("monitoring is down")

	websocket_connected.connect(broken)
	try:
		async with WebSocketSession(app, "/ws/echo/") as ws:
			# When
			await ws.send_text("still works")
			reply = await ws.receive()
	finally:
		websocket_connected.disconnect(broken)

	# Then
	assert reply == "still works"


async def test_stats_count_connections_and_messages(app):
	# Given
	before = get_stats()

	# When
	async with WebSocketSession(app, "/ws/echo/") as ws:
		for text in ("a", "b"):
			await ws.send_text(text)
			await ws.receive()
		during = get_stats()

	# Then
	assert deltas(before, during) == {
		"connections": 1,
		"connections_opened": 1,
		"messages_received": 2,
		"messages_sent": 2,
	}
	assert deltas(before, get_stats()) == {
		"connections_opened": 1,
		"connections_closed": 1,
		"messages_received": 2,
		"messages_sent": 2,
	}


async def test_subscription_overflow_is_reported_once():
	# Given: a subscriber that can hold one message and never reads in time.
	backend = MemoryPubSub("overflow", {"BACKEND": MEMORY})
	before = get_stats()["subscriptions_overflowed"]
	with received(subscription_overflowed) as calls:
		async with backend.subscribe("news", queue_size=1) as subscription:
			for n in range(3):
				await backend.apublish("news", n)
			await asyncio.sleep(0)

			# When
			with pytest.raises(SubscriptionOverflow):
				async for _ in subscription:
					pass

	# Then
	assert [(call["sender"], call["topic"]) for call in calls] == [
		(MemoryPubSub, "news")
	]
	assert get_stats()["subscriptions_overflowed"] == before + 1
	await backend.aclose()
