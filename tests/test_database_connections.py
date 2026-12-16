"""
Database connections of long-lived websockets.

An HTTP request checks its database connections when it starts and closes
them when it ends (CONN_MAX_AGE, CONN_HEALTH_CHECKS). A websocket may last
for hours: these tests kill its PostgreSQL connection from the server side,
as an idle timeout, a failover or a restart would, and check what the next
query sees.
"""

import asyncio
import threading
from collections.abc import Iterator
from dataclasses import dataclass
from typing import Any

import psycopg
import pytest
from django.db import connections
from django.test import override_settings

from backends import POSTGRES_URLS
from django_asgi_realtime import threads
from django_asgi_realtime.handler import RealtimeASGIHandler
from django_asgi_realtime.threads import ExecutorPool, SyncExecutor
from wsdriver import WebSocketSession

needs_postgres = pytest.mark.skipif(
	not POSTGRES_URLS, reason="POSTGRES_URLS is not set"
)


@dataclass
class FakeConnection:
	errors_occurred: bool = False


class FakeConnections:
	"""Stands in for django.db.connections inside the worker threads."""

	def __init__(self) -> None:
		self.connection = FakeConnection()
		self.closed_in: list[str] = []

	def all(self, initialized_only: bool = False) -> list[FakeConnection]:
		return [self.connection]

	def close_all(self) -> None:
		self.closed_in.append(threading.current_thread().name)


@pytest.fixture
def checks(monkeypatch: pytest.MonkeyPatch) -> list[str]:
	"""Record every close_old_connections() call, with the thread it ran in."""
	calls: list[str] = []
	monkeypatch.setattr(
		threads,
		"close_old_connections",
		lambda: calls.append(threading.current_thread().name),
	)
	return calls


@pytest.fixture
def fake_connections(monkeypatch: pytest.MonkeyPatch) -> FakeConnections:
	fake = FakeConnections()
	monkeypatch.setattr(threads, "connections", fake)
	return fake


def run_jobs(executor: SyncExecutor, count: int) -> list[str]:
	results = [executor.submit(lambda: "done").result() for _ in range(count)]
	executor.shutdown(wait=True)
	return results


@pytest.mark.parametrize(
	"interval, expected_checks",
	[
		pytest.param(None, 0, id="disabled"),
		pytest.param(0, 3, id="before-every-job"),
		pytest.param(3600, 1, id="once-per-interval"),
	],
)
def test_threads_check_their_connections_before_running_code(
	checks, fake_connections, interval, expected_checks
):
	# Given
	executor = SyncExecutor("check", interval)

	# When
	results = run_jobs(executor, 3)

	# Then
	assert results == ["done"] * 3
	assert checks == ["check_0"] * expected_checks


def test_a_database_error_triggers_a_check_before_the_interval(
	checks, fake_connections
):
	# Given
	executor = SyncExecutor("check", 3600)
	executor.submit(lambda: None).result()

	# When: a query failed in the previous job.
	fake_connections.connection.errors_occurred = True
	run_jobs(executor, 1)

	# Then
	assert len(checks) == 2


def test_a_failing_check_does_not_fail_the_job(monkeypatch, fake_connections):
	# Given
	def broken() -> None:
		raise RuntimeError("the database is gone")

	monkeypatch.setattr(threads, "close_old_connections", broken)
	executor = SyncExecutor("check", 0)

	# When
	results = run_jobs(executor, 1)

	# Then
	assert results == ["done"]


def test_shutdown_closes_the_connections_of_every_thread(fake_connections):
	# Given
	pool = ExecutorPool(2, check_interval=None)
	executors = [pool._executor(), pool._executor()]

	# When
	pool.shutdown()
	for executor in executors:
		executor.shutdown(wait=True)

	# Then
	assert sorted(fake_connections.closed_in) == [
		"realtime-sync-0_0",
		"realtime-sync-1_0",
	]


def test_negative_check_intervals_are_refused():
	# When / Then
	with pytest.raises(ValueError, match="DATABASE_CHECK_INTERVAL"):
		ExecutorPool(1, check_interval=-1)


@pytest.fixture
def database_settings(request: pytest.FixtureRequest) -> Iterator[None]:
	"""Apply ``(CONN_MAX_AGE, CONN_HEALTH_CHECKS)`` to the postgres alias."""
	max_age, health_checks = request.param
	settings_dict = connections.settings["postgres"]
	original = dict(settings_dict)
	settings_dict["CONN_MAX_AGE"] = max_age
	settings_dict["CONN_HEALTH_CHECKS"] = health_checks
	yield
	settings_dict.clear()
	settings_dict.update(original)


async def terminate(pid: int) -> None:
	"""Kill a server process as an idle timeout or a restart would."""
	async with await psycopg.AsyncConnection.connect(
		POSTGRES_URLS[0], autocommit=True
	) as admin:
		await admin.execute("SELECT pg_terminate_backend(%s)", [pid])
		async with asyncio.timeout(5):
			while True:
				cursor = await admin.execute(
					"SELECT 1 FROM pg_stat_activity WHERE pid = %s", [pid]
				)
				if await cursor.fetchone() is None:
					return
				await asyncio.sleep(0.01)


async def ask_pid(ws: WebSocketSession) -> dict[str, Any]:
	await ws.send_text("postgres")
	return await ws.receive_json()


def outcome(reply: dict[str, Any], killed: int) -> str:
	if "error" in reply:
		return "error"
	return "same connection" if reply["pid"] == killed else "new connection"


@pytest.mark.postgres
@needs_postgres
@pytest.mark.django_db(databases=["postgres"], transaction=True)
@pytest.mark.parametrize(
	"database_settings, realtime, expected",
	[
		pytest.param(
			(0, False),
			{"DATABASE_CHECK_INTERVAL": None},
			["error", "error"],
			id="without-checks-the-connection-stays-broken",
		),
		pytest.param(
			(0, False),
			{"DATABASE_CHECK_INTERVAL": 0},
			["new connection", "new connection"],
			id="conn-max-age-0-reconnects",
		),
		pytest.param(
			(None, True),
			{"DATABASE_CHECK_INTERVAL": 0},
			["new connection", "new connection"],
			id="health-checks-reconnect",
		),
		pytest.param(
			(None, False),
			{"DATABASE_CHECK_INTERVAL": 3600},
			["error", "new connection"],
			id="persistent-recovers-after-one-error",
		),
	],
	indirect=["database_settings"],
)
async def test_a_killed_database_connection(database_settings, realtime, expected):
	# Given: one thread, so every query runs where the first one did.
	with override_settings(REALTIME={"THREAD_POOL_SIZE": 1, **realtime}):
		app = RealtimeASGIHandler()
	try:
		async with WebSocketSession(app, "/ws/database-pid/") as ws:
			killed = (await ask_pid(ws))["pid"]
			await terminate(killed)

			# When
			replies = [await ask_pid(ws), await ask_pid(ws)]
	finally:
		app.sync_executors.shutdown()

	# Then
	assert [outcome(reply, killed) for reply in replies] == expected


async def pids_over_time(realtime: dict[str, Any], pauses: list[float]) -> list[int]:
	"""Ask for the PID, then again after each pause, on one connection."""
	with override_settings(REALTIME={"THREAD_POOL_SIZE": 1, **realtime}):
		app = RealtimeASGIHandler()
	try:
		async with WebSocketSession(app, "/ws/database-pid/") as ws:
			pids = [(await ask_pid(ws))["pid"]]
			for pause in pauses:
				await asyncio.sleep(pause)
				pids.append((await ask_pid(ws))["pid"])
	finally:
		app.sync_executors.shutdown()
	return pids


@pytest.mark.postgres
@needs_postgres
@pytest.mark.django_db(databases=["postgres"], transaction=True)
@pytest.mark.parametrize("database_settings", [(None, True)], indirect=True)
async def test_a_healthy_persistent_connection_is_reused(database_settings):
	# Given: CONN_MAX_AGE=None with health checks, checked before every job.
	realtime = {"DATABASE_CHECK_INTERVAL": 0}

	# When
	pids = await pids_over_time(realtime, [0, 0])

	# Then
	assert len(set(pids)) == 1


@pytest.mark.postgres
@needs_postgres
@pytest.mark.django_db(databases=["postgres"], transaction=True)
@pytest.mark.parametrize("database_settings", [(0, False)], indirect=True)
async def test_conn_max_age_0_renews_the_connection_once_per_interval(
	database_settings,
):
	# Given
	realtime = {"DATABASE_CHECK_INTERVAL": 0.2}

	# When: one query right away, one after the interval.
	first, within, after = await pids_over_time(realtime, [0, 0.3])

	# Then
	assert first == within
	assert after != first
