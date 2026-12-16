"""
SQLite backend: cross-process pub/sub on one machine, with no extra services.

Why a dedicated backend instead of DatabasePubSub on SQLite:

- It uses its own file. SQLite has a single writer lock per database, so
  sharing the application's database would make every publish compete with
  the application's writes ("database is locked").
- ``PRAGMA data_version`` changes only when another connection commits, and
  reading it costs almost nothing. Polling it every few milliseconds gives
  low latency; the message table is queried only when something changed.
- SQLite serialises writers, so ids are assigned in commit order: the cursor
  can never skip a message, unlike sequences in client/server databases.

Use it for single-machine deployments with several worker processes
(``uvicorn --workers 4``). For several machines use Redis or PostgreSQL.
"""

import asyncio
import json
import sqlite3
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any

from ..base import BasePubSub, Message, parse_integer_id

SCHEMA = """
CREATE TABLE IF NOT EXISTS realtime_message (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	topic TEXT NOT NULL,
	payload TEXT NOT NULL,
	created_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS realtime_message_topic_id ON realtime_message (topic, id);
CREATE INDEX IF NOT EXISTS realtime_message_created_at ON realtime_message (created_at);
"""

type Pending = tuple[str, str, asyncio.Future[str]]


class SQLitePubSub(BasePubSub):
	"""
	``LOCATION`` is the path of the SQLite file (created if missing).

	OPTIONS:

	- ``POLL_INTERVAL``: seconds between ``data_version`` checks (0.005).
	- ``BATCH_SIZE``: rows read per query at most (1000).
	- ``RETENTION``: seconds messages are kept (3600). The newest message is
	  always kept, so recovery can tell what was trimmed.
	- ``TRIM_INTERVAL``: seconds between deletions of old messages (60).
	- ``BUSY_TIMEOUT``: seconds to wait for the write lock (5).
	"""

	supports_history = True

	def __init__(self, alias: str, params: dict[str, Any]) -> None:
		super().__init__(alias, params)
		if not self.location:
			raise ValueError("SQLitePubSub needs LOCATION (the path of a SQLite file).")
		self.poll_interval: float = self.options.get("POLL_INTERVAL", 0.005)
		self.batch_size: int = self.options.get("BATCH_SIZE", 1000)
		self.retention: float = self.options.get("RETENTION", 3600)
		self.trim_interval: float = self.options.get("TRIM_INTERVAL", 60)
		self.busy_timeout: float = self.options.get("BUSY_TIMEOUT", 5.0)
		# sqlite3 connections belong to the thread that created them: every
		# database call of this backend runs in this single thread.
		self._executor = ThreadPoolExecutor(
			max_workers=1, thread_name_prefix="realtime-sqlite"
		)
		self._writer: sqlite3.Connection | None = None
		self._reader: sqlite3.Connection | None = None
		self._data_version: int | None = None
		self._cursor = 0
		# Per topic: the newest id when it got its first local subscriber.
		self._starts: dict[str, int] = {}
		self._last_trim = time.monotonic()
		self._pending: list[Pending] = []
		self._flusher: asyncio.Task[None] | None = None
		self._poller: asyncio.Task[None] | None = None

	async def _run[T](self, function: Any, *args: Any) -> T:
		return await asyncio.get_running_loop().run_in_executor(
			self._executor, function, *args
		)

	# Everything below with a _sync suffix runs in the backend's thread.

	def _connect_sync(self) -> sqlite3.Connection:
		conn = sqlite3.connect(
			self.location, timeout=self.busy_timeout, isolation_level=None
		)
		conn.execute("PRAGMA journal_mode=WAL")
		conn.execute("PRAGMA synchronous=NORMAL")
		return conn

	def _open_sync(self) -> None:
		if self._writer is None:
			self._writer = self._connect_sync()
			self._writer.executescript(SCHEMA)
			self._reader = self._connect_sync()

	# Publishing: messages queued in the same loop iteration share a transaction.

	async def _publish(self, topic: str, payload: str) -> str:
		future: asyncio.Future[str] = asyncio.get_running_loop().create_future()
		self._pending.append((topic, payload, future))
		if self._flusher is None or self._flusher.done():
			self._flusher = self._start_task(
				self._flush_loop(), f"sqlite-flush-{self.alias}"
			)
		return await future

	async def _flush_loop(self) -> None:
		while self._pending:
			await asyncio.sleep(0)
			batch, self._pending = self._pending, []
			try:
				ids = await self._run(self._insert_sync, [(t, p) for t, p, _ in batch])
			except BaseException as exc:
				for _, _, future in batch:
					if not future.done():
						future.set_exception(
							exc
							if isinstance(exc, Exception)
							else RuntimeError("Cancelled")
						)
				if not isinstance(exc, Exception):
					raise
				continue
			for (_, _, future), message_id in zip(batch, ids, strict=True):
				if not future.done():
					future.set_result(str(message_id))

	def _insert_sync(self, rows: list[tuple[str, str]]) -> list[int]:
		self._open_sync()
		assert self._writer is not None
		now = time.time()
		ids = []
		self._writer.execute("BEGIN IMMEDIATE")
		try:
			for topic, payload in rows:
				cursor = self._writer.execute(
					"INSERT INTO realtime_message (topic, payload, created_at) VALUES (?, ?, ?)",
					(topic, payload, now),
				)
				ids.append(cursor.lastrowid)
			if time.monotonic() - self._last_trim > self.trim_interval:
				self._last_trim = time.monotonic()
				self._writer.execute(
					"DELETE FROM realtime_message WHERE created_at < ?"
					" AND id < (SELECT MAX(id) FROM realtime_message)",
					(now - self.retention,),
				)
			self._writer.execute("COMMIT")
		except BaseException:
			self._writer.execute("ROLLBACK")
			raise
		return ids

	# Listening.

	async def _listen(self, topic: str) -> None:
		latest = await self._run(self._latest_id_sync)
		self._starts[topic] = latest
		if self._poller is None or self._poller.done():
			self._cursor = latest
			self._poller = self._start_task(
				self._poll_loop(), f"sqlite-poll-{self.alias}"
			)

	async def _unlisten(self, topic: str) -> None:
		self._starts.pop(topic, None)

	def _latest_id_sync(self) -> int:
		self._open_sync()
		assert self._reader is not None
		row = self._reader.execute(
			"SELECT COALESCE(MAX(id), 0) FROM realtime_message"
		).fetchone()
		return row[0]

	async def _poll_loop(self) -> None:
		while True:
			topics = self.topics
			if not topics:
				# Nobody listens: stop, and restart from the newest id later so
				# a new subscriber never gets messages published before it.
				self._poller = None
				return
			rows, more = await self._run(self._poll_sync, topics)
			for message_id, topic, payload in rows:
				self._cursor = message_id
				if message_id > self._starts.get(topic, message_id):
					self._dispatch_payload(topic, payload, str(message_id))
			if not more:
				await asyncio.sleep(self.poll_interval)

	def _poll_sync(self, topics: list[str]) -> tuple[list[tuple[int, str, str]], bool]:
		assert self._reader is not None
		version = self._reader.execute("PRAGMA data_version").fetchone()[0]
		if version == self._data_version:
			return [], False
		placeholders = ",".join("?" * len(topics))
		rows = self._reader.execute(
			f"SELECT id, topic, payload FROM realtime_message "
			f"WHERE id > ? AND topic IN ({placeholders}) ORDER BY id LIMIT ?",
			(self._cursor, *topics, self.batch_size),
		).fetchall()
		more = len(rows) == self.batch_size
		if not more:
			# Only remember the version once everything up to it was read.
			self._data_version = version
		return rows, more

	# History and shutdown.

	async def _last_id(self, topic: str) -> str:
		return str(await self._run(self._latest_id_sync))

	async def _history_intact(self, topic: str, since: str) -> bool:
		# See DatabasePubSub._history_intact().
		return await self._run(self._history_intact_sync, parse_integer_id(since) + 1)

	def _history_intact_sync(self, message_id: int) -> bool:
		self._open_sync()
		assert self._reader is not None
		row = self._reader.execute(
			"SELECT EXISTS (SELECT 1 FROM realtime_message WHERE id <= ?)"
			" OR NOT EXISTS (SELECT 1 FROM realtime_message)",
			(message_id,),
		).fetchone()
		return bool(row[0])

	async def ahistory(self, topic: str, since: str, limit: int = 100) -> list[Message]:
		after = parse_integer_id(since)
		rows = await self._run(self._history_sync, topic, after, limit)
		return [
			Message(topic, json.loads(payload), str(message_id))
			for message_id, payload in rows
		]

	def _history_sync(
		self, topic: str, since: int, limit: int
	) -> list[tuple[int, str]]:
		self._open_sync()
		assert self._reader is not None
		return self._reader.execute(
			"SELECT id, payload FROM realtime_message WHERE topic = ? AND id > ? ORDER BY id LIMIT ?",
			(topic, since, limit),
		).fetchall()

	def _close_sync(self) -> None:
		for conn in (self._writer, self._reader):
			if conn is not None:
				conn.close()
		self._writer = self._reader = None

	async def aclose(self) -> None:
		await super().aclose()
		pending, self._pending = self._pending, []
		for _, _, future in pending:
			if not future.done():
				future.set_exception(
					RuntimeError(f"Pub/sub backend {self.alias!r} closed.")
				)
		await self._run(self._close_sync)
		self._executor.shutdown(wait=False)
