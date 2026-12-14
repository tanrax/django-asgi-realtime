"""
Bounded threads for the synchronous code that websocket connections run.

Django gives every HTTP request its own ThreadSensitiveContext, so the sync
parts of a request (ORM calls, sync middleware) get a thread for as long as
the request lives. A websocket lives for minutes or hours: one thread per
connection means thousands of idle threads (and database connections).

Instead, every connection borrows one of ``THREAD_POOL_SIZE`` single-thread
executors, round-robin. Sync calls stay thread-sensitive (one connection
always uses the same thread), but the number of threads is bounded.
"""

import inspect
import itertools
import threading
from concurrent.futures import ThreadPoolExecutor

from asgiref.sync import AsyncToSync, ThreadSensitiveContext

# asgiref >= 3.13 accepts an executor owned by the caller.
SUPPORTS_SHARED_EXECUTORS = (
	"executor" in inspect.signature(ThreadSensitiveContext).parameters
)


class ExecutorPool:
	def __init__(self, size: int) -> None:
		if size < 1:
			raise ValueError("THREAD_POOL_SIZE must be at least 1.")
		self.size = size
		self._executors: list[ThreadPoolExecutor] = []
		self._lock = threading.Lock()
		self._turn = itertools.count()

	def _executor(self) -> ThreadPoolExecutor:
		index = next(self._turn) % self.size
		with self._lock:
			while len(self._executors) <= index:
				number = len(self._executors)
				self._executors.append(
					ThreadPoolExecutor(
						max_workers=1, thread_name_prefix=f"realtime-sync-{number}"
					)
				)
			return self._executors[index]

	def context(self) -> ThreadSensitiveContext:
		"""The ThreadSensitiveContext a new connection should run in."""
		if not SUPPORTS_SHARED_EXECUTORS:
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
			executor.shutdown(wait=False)
