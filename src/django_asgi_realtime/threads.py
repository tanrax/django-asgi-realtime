"""
Bounded threads for the synchronous code that websocket connections run.

Django gives every HTTP request its own ThreadSensitiveContext, so the sync
parts of a request (ORM calls, sync middleware) get a thread for as long as
the request lives. A websocket lives for minutes or hours: one thread per
connection means thousands of idle threads (and database connections).

Instead, every connection borrows one of ``THREAD_POOL_SIZE`` single-thread
executors, round-robin. Sync calls stay thread-sensitive (one connection
always uses the same thread), but the number of threads is bounded.

Database connections belong to threads, so these threads keep theirs for
hours. Django only checks them when a request starts and ends; here each
thread checks its own before running code, every ``DATABASE_CHECK_INTERVAL``
seconds and after any database error. See SyncExecutor.
"""

import inspect
import itertools
import logging
import math
import threading
import time
from collections.abc import Callable
from concurrent.futures import Future, ThreadPoolExecutor
from typing import Any

from asgiref.sync import AsyncToSync, ThreadSensitiveContext
from django.db import close_old_connections, connections

logger = logging.getLogger("django_asgi_realtime")

# asgiref >= 3.13 accepts an executor owned by the caller.
SUPPORTS_SHARED_EXECUTORS = (
	"executor" in inspect.signature(ThreadSensitiveContext).parameters
)


class SyncExecutor(ThreadPoolExecutor):
	"""
	One thread that keeps its database connections healthy.

	Before running a job, the thread runs Django's close_old_connections(),
	what an HTTP request does when it starts, if ``check_interval`` seconds
	have passed since the last time or if a database error occurred since.
	That closes connections past CONN_MAX_AGE, unusable ones and, with
	CONN_HEALTH_CHECKS, dead ones; the job then opens a new one. It runs in
	the same thread, so it costs no extra hop.
	"""

	def __init__(self, name: str, check_interval: float | None) -> None:
		super().__init__(max_workers=1, thread_name_prefix=name)
		self.check_interval = check_interval
		self._checked = -math.inf  # only used from the worker thread

	def submit[T](
		self, fn: Callable[..., T], /, *args: Any, **kwargs: Any
	) -> Future[T]:
		if self.check_interval is None:
			return super().submit(fn, *args, **kwargs)
		return super().submit(self._run, fn, args, kwargs)

	def _run[T](
		self, fn: Callable[..., T], args: tuple[Any, ...], kwargs: dict[str, Any]
	) -> T:
		self.check_connections()
		return fn(*args, **kwargs)

	def check_connections(self) -> None:
		assert self.check_interval is not None
		now = time.monotonic()
		if now - self._checked < self.check_interval and not any(
			connection.errors_occurred
			for connection in connections.all(initialized_only=True)
		):
			return
		self._checked = now
		try:
			close_old_connections()
		except Exception:
			# Never fail the job because of the check: at worst, the job
			# meets the broken connection, as it would without the check.
			logger.exception("Could not check the database connections")


class ExecutorPool:
	def __init__(self, size: int, check_interval: float | None = None) -> None:
		if size < 1:
			raise ValueError("THREAD_POOL_SIZE must be at least 1.")
		if check_interval is not None and check_interval < 0:
			raise ValueError("DATABASE_CHECK_INTERVAL must be None or at least 0.")
		self.size = size
		self.check_interval = check_interval
		self._executors: list[ThreadPoolExecutor] = []
		self._lock = threading.Lock()
		self._turn = itertools.count()

	def _executor(self) -> ThreadPoolExecutor:
		index = next(self._turn) % self.size
		with self._lock:
			while len(self._executors) <= index:
				number = len(self._executors)
				self._executors.append(
					SyncExecutor(f"realtime-sync-{number}", self.check_interval)
				)
			return self._executors[index]

	def context(self) -> ThreadSensitiveContext:
		"""The ThreadSensitiveContext a new connection should run in."""
		if not SUPPORTS_SHARED_EXECUTORS:
			# asgiref picks a thread per connection; no database checks.
			return ThreadSensitiveContext()
		if getattr(AsyncToSync.executors, "current", None) is not None:
			# Under async_to_sync (Django's TestCase, a sync caller): keep the
			# caller's thread, so the code sees the same database connection
			# and transaction.
			return ThreadSensitiveContext()
		return ThreadSensitiveContext(executor=self._executor())

	def shutdown(self) -> None:
		with self._lock:
			executors, self._executors = self._executors, []
		for executor in executors:
			# Queued before the shutdown, so it runs before the thread exits.
			executor.submit(connections.close_all)
			executor.shutdown(wait=False)
