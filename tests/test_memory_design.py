"""The per-connection footprint: what an idle connection is allowed to cost."""

import asyncio

import pytest

from django_asgi_realtime.connection import Mailbox
from django_asgi_realtime.testing import WebSocketTestSession


async def test_mailbox_is_fifo():
	# Given
	mailbox = Mailbox(10)

	# When
	for n in range(3):
		await mailbox.put({"n": n})
	received = [await mailbox.get() for _ in range(3)]

	# Then
	assert received == [{"n": 0}, {"n": 1}, {"n": 2}]


async def test_mailbox_put_waits_when_full():
	# Given
	mailbox = Mailbox(1)
	await mailbox.put({"n": 0})
	put = asyncio.create_task(mailbox.put({"n": 1}))
	await asyncio.sleep(0)

	# When
	waited = not put.done()
	await mailbox.get()
	await put

	# Then
	assert waited
	assert len(mailbox) == 1


async def test_mailbox_get_waits_for_an_item():
	# Given
	mailbox = Mailbox(1)
	get = asyncio.create_task(mailbox.get())
	await asyncio.sleep(0)

	# When
	await mailbox.put({"late": True})

	# Then
	assert await get == {"late": True}


async def test_mailbox_refuses_two_concurrent_receivers():
	# Given
	mailbox = Mailbox(1)
	first = asyncio.create_task(mailbox.get())
	await asyncio.sleep(0)

	# When / Then
	with pytest.raises(RuntimeError, match="Another task"):
		await mailbox.get()
	first.cancel()


async def test_mailbox_holds_no_buffer_while_idle():
	# Given
	mailbox = Mailbox(4)
	await mailbox.put({"n": 0})

	# When
	await mailbox.get()

	# Then
	assert mailbox._items is None


async def test_an_idle_connection_runs_only_the_reader_task(app):
	# Given
	before = len(asyncio.all_tasks())

	# When
	async with WebSocketTestSession(app, "/ws/echo/") as ws:
		await ws.send_text("hi")
		await ws.receive()
		during = len(asyncio.all_tasks())

	# Then: the connection's own task (the app) plus its reader. No writer,
	# no separate task for the view, no heartbeat task by default.
	assert during - before == 2
