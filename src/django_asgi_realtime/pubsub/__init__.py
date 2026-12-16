"""
Configurable pub/sub, in the spirit of ``django.core.cache``.

Settings::

    PUBSUB = {
        "default": {
            "BACKEND": "django_asgi_realtime.pubsub.backends.redis.RedisPubSub",
            "LOCATION": "redis://localhost:6379/0",
            "OPTIONS": {...},
        },
    }

Usage::

    from django_asgi_realtime.pubsub import apublish, pubsubs, publish_on_commit

    await apublish("chat:42", {"text": "hi"})
    async with pubsubs["default"].subscribe("chat:42") as subscription:
        async for message in subscription:
            ...
"""

import asyncio
import functools
import weakref
from typing import Any

from asgiref.sync import async_to_sync
from django.conf import settings
from django.core.exceptions import ImproperlyConfigured
from django.core.signals import setting_changed
from django.db import transaction
from django.utils.module_loading import import_string

from .base import (
	BasePubSub,
	InvalidMessageId,
	Message,
	Recovery,
	Subscription,
	SubscriptionOverflow,
)

DEFAULT_PUBSUB_ALIAS = "default"
DEFAULT_SETTINGS = {
	DEFAULT_PUBSUB_ALIAS: {
		"BACKEND": "django_asgi_realtime.pubsub.backends.memory.MemoryPubSub"
	},
}


class PubSubHandler:
	"""
	Give access to one backend instance per alias *and per event loop*.

	Unlike cache connections, a pub/sub backend owns long-lived tasks and
	sockets (a Redis subscription, a LISTEN connection), which are bound to
	the loop that created them. The ASGI server runs one loop per process, so
	in production this means one instance per alias and process.
	"""

	def __init__(self) -> None:
		self._backends: weakref.WeakKeyDictionary[
			asyncio.AbstractEventLoop, dict[str, BasePubSub]
		] = weakref.WeakKeyDictionary()

	@property
	def settings(self) -> dict[str, dict[str, Any]]:
		return getattr(settings, "PUBSUB", DEFAULT_SETTINGS)

	def create(self, alias: str) -> BasePubSub:
		try:
			params = self.settings[alias]
		except KeyError:
			raise ImproperlyConfigured(
				f"The pub/sub alias {alias!r} is not in PUBSUB."
			) from None
		backend_class = import_string(params["BACKEND"])
		return backend_class(alias, params)

	def __getitem__(self, alias: str) -> BasePubSub:
		loop = asyncio.get_running_loop()
		backends = self._backends.setdefault(loop, {})
		if alias not in backends or backends[alias].closed:
			backends[alias] = self.create(alias)
		return backends[alias]

	def exists(self, alias: str) -> bool:
		try:
			loop = asyncio.get_running_loop()
		except RuntimeError:
			return False
		backend = self._backends.get(loop, {}).get(alias)
		return backend is not None and not backend.closed

	async def aclose_all(self) -> None:
		backends = self._backends.pop(asyncio.get_running_loop(), {})
		await asyncio.gather(*(backend.aclose() for backend in backends.values()))

	def reset(self) -> None:
		"""Forget all instances (for tests). Does not close them."""
		self._backends = weakref.WeakKeyDictionary()


pubsubs = PubSubHandler()


def _reset_on_setting_change(*, setting: str, **kwargs: Any) -> None:
	if setting == "PUBSUB":
		pubsubs.reset()


setting_changed.connect(_reset_on_setting_change)


async def apublish(
	topic: str, data: Any, *, using: str = DEFAULT_PUBSUB_ALIAS
) -> str | None:
	return await pubsubs[using].apublish(topic, data)


async def _publish_from_sync(topic: str, data: Any, using: str) -> str | None:
	if pubsubs.exists(using):
		# We are back on the server's loop (sync view -> async_to_sync).
		return await pubsubs[using].apublish(topic, data)
	# A loop created just for this call (management command, task worker):
	# use a short-lived backend instead of leaking one bound to a dead loop.
	backend = pubsubs.create(using)
	try:
		return await backend.apublish(topic, data)
	finally:
		await backend.aclose()


def publish(topic: str, data: Any, *, using: str = DEFAULT_PUBSUB_ALIAS) -> str | None:
	"""Synchronous publish, for sync views, signals, tasks and commands."""
	try:
		asyncio.get_running_loop()
	except RuntimeError:
		return async_to_sync(_publish_from_sync)(topic, data, using)
	raise RuntimeError("publish() was called from async code; use 'await apublish()'.")


async def alast_id(topic: str, *, using: str = DEFAULT_PUBSUB_ALIAS) -> str | None:
	"""
	The id to pass as ``since`` to recover what is published to ``topic`` from
	now on, or None if the backend keeps no history. Call it before loading
	the data a page renders, so nothing published in between is lost.
	"""
	return await pubsubs[using].alast_id(topic)


async def _last_id_from_sync(topic: str, using: str) -> str | None:
	if pubsubs.exists(using):
		return await pubsubs[using].alast_id(topic)
	backend = pubsubs.create(using)
	try:
		return await backend.alast_id(topic)
	finally:
		await backend.aclose()


def last_id(topic: str, *, using: str = DEFAULT_PUBSUB_ALIAS) -> str | None:
	"""Synchronous alast_id(), for sync views."""
	try:
		asyncio.get_running_loop()
	except RuntimeError:
		return async_to_sync(_last_id_from_sync)(topic, using)
	raise RuntimeError("last_id() was called from async code; use 'await alast_id()'.")


def publish_on_commit(
	topic: str,
	data: Any,
	*,
	using: str = DEFAULT_PUBSUB_ALIAS,
	database: str | None = None,
) -> None:
	"""
	Publish once the current transaction on ``database`` commits.

	Subscribers never see changes that were rolled back, and never receive a
	notification before the data they will query is visible. Outside of a
	transaction the message is published immediately.
	"""
	transaction.on_commit(
		functools.partial(publish, topic, data, using=using),
		using=database,
		robust=True,
	)


__all__ = [
	"DEFAULT_PUBSUB_ALIAS",
	"BasePubSub",
	"InvalidMessageId",
	"Message",
	"PubSubHandler",
	"Recovery",
	"Subscription",
	"SubscriptionOverflow",
	"alast_id",
	"apublish",
	"last_id",
	"publish",
	"publish_on_commit",
	"pubsubs",
]
