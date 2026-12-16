"""Phase 5: presence over the endpoint and across nodes."""

import asyncio

import pytest
from django.utils.module_loading import import_string

from backends import MEMORY, backend_params, isolate
from django_asgi_realtime.presence import PresenceTracker
from mux import Mux
from wsdriver import WebSocketSession

pytestmark = pytest.mark.django_db(transaction=True)


def keys(grouped):
	return {key: len(value["metas"]) for key, value in grouped.items()}


async def test_subscriber_gets_the_presence_state(app):
	# Given
	async with WebSocketSession(app, "/realtime/") as ws:
		mux = Mux(ws)

		# When
		await mux.call("subscribe", topic="chat:lobby")
		state = await mux.next("presence_state")

	# Then
	assert keys(state["state"]) == {"anonymous": 1}


async def test_joins_and_leaves_are_broadcast(app):
	# Given
	async with WebSocketSession(app, "/realtime/") as alice:
		alice_mux = Mux(alice)
		await alice_mux.call("subscribe", topic="chat:room1")
		await alice_mux.next("presence_state")

		# When
		async with WebSocketSession(app, "/realtime/") as bob:
			await Mux(bob).call("subscribe", topic="chat:room1")
			joined = await alice_mux.next("presence_diff")
		left = await alice_mux.next("presence_diff")

	# Then
	assert keys(joined["joins"]) == {"anonymous": 1}
	assert keys(left["leaves"]) == {"anonymous": 1}


async def test_unsubscribe_leaves_presence(app):
	# Given
	async with (
		WebSocketSession(app, "/realtime/") as alice,
		WebSocketSession(app, "/realtime/") as bob,
	):
		alice_mux, bob_mux = Mux(alice), Mux(bob)
		await alice_mux.call("subscribe", topic="chat:room2")
		await bob_mux.call("subscribe", topic="chat:room2")
		await alice_mux.next("presence_diff")

		# When
		await bob_mux.call("unsubscribe", topic="chat:room2")
		left = await alice_mux.next("presence_diff")

	# Then
	assert keys(left["leaves"]) == {"anonymous": 1}


@pytest.fixture(params=backend_params())
async def two_nodes(request):
	"""Two trackers, each on its own backend instance, like two processes."""
	config = isolate(request.param)
	if config["BACKEND"] == MEMORY:
		shared = import_string(MEMORY)("p", config)
		backends = [shared, shared]  # memory cannot cross instances
	else:
		backends = [
			import_string(config["BACKEND"])(name, config) for name in ("a", "b")
		]
	nodes = [
		PresenceTracker(backend, node=name, interval=0.05)
		for backend, name in zip(backends, ("a", "b"), strict=True)
	]
	yield nodes
	for node in nodes:
		await node.aclose()
	for backend in {id(b): b for b in backends}.values():
		await backend.aclose()


async def wait_until(condition, timeout=2.0):
	async with asyncio.timeout(timeout):
		while not condition():
			await asyncio.sleep(0.01)


async def test_presence_is_shared_between_nodes(two_nodes):
	# Given
	a, b = two_nodes
	await a.track("room", "conn-1", "ada", {"device": "phone"})

	# When: node b starts following the topic later and asks for a sync.
	diffs = await b.watch("room")
	await wait_until(lambda: b.list("room"))

	# Then
	assert b.list("room") == {"ada": {"metas": [{"device": "phone", "ref": "conn-1"}]}}
	assert keys((await diffs.get())["joins"]) == {"ada": 1}


async def test_one_user_with_two_connections_is_listed_once(two_nodes):
	# Given
	a, b = two_nodes
	await b.watch("room")

	# When
	await a.track("room", "tab-1", "ada", {})
	await a.track("room", "tab-2", "ada", {})
	await wait_until(lambda: keys(b.list("room")) == {"ada": 2})

	# Then
	assert keys(a.list("room")) == {"ada": 2}


async def test_members_of_a_silent_node_expire(two_nodes):
	# Given
	a, b = two_nodes
	diffs = await b.watch("room")
	await a.track("room", "conn-1", "ada", {})
	await diffs.get()

	# When: node a dies without saying goodbye.
	await a.aclose()
	left = await asyncio.wait_for(diffs.get(), 2)

	# Then
	assert keys(left["leaves"]) == {"ada": 1}
	assert b.list("room") == {}


@pytest.mark.parametrize(
	"tracked, expected",
	[
		pytest.param([], 0, id="nobody"),
		pytest.param([("a", "tab-1", "ada")], 1, id="one-connection"),
		pytest.param(
			[("a", "tab-1", "ada"), ("b", "tab-2", "ada")], 1, id="one-user-two-nodes"
		),
		pytest.param(
			[("a", "tab-1", "ada"), ("a", "tab-2", "ada"), ("b", "tab-3", "bob")],
			2,
			id="two-users",
		),
	],
)
async def test_count_counts_users_across_nodes(two_nodes, tracked, expected):
	# Given
	nodes = dict(zip(("a", "b"), two_nodes, strict=True))
	await nodes["a"].watch("room")
	for node, ref, key in tracked:
		await nodes[node].track("room", ref, key, {})

	# When
	await wait_until(
		lambda: (
			sum(len(m["metas"]) for m in nodes["a"].list("room").values())
			== len(tracked)
		)
	)
	count = nodes["a"].count("room")

	# Then
	assert count == expected
