"""
Topics that clients subscribe to through the multiplexed endpoint.

Declare them in a ``realtime.py`` module of any installed app; it is imported
when Django starts, like ``admin.py``::

    from django_asgi_realtime.topics import Topic, register

    @register
    class ChatRoom(Topic):
        pattern = "chat:<int:room_id>"
        presence = True

        async def authorize(self, user, topic, params):
            return await Membership.objects.filter(
                user=user, room_id=params["room_id"]
            ).aexists()

Patterns use Django's path converters (``int``, ``slug``, ``uuid``, ``str``
and any registered with ``register_converter``). ``str`` stops at ``/``;
use ``slug`` or a custom converter for other separators.
"""

import re
from typing import TYPE_CHECKING, Any, ClassVar

from django.core.exceptions import ImproperlyConfigured, PermissionDenied
from django.http import HttpRequest
from django.urls.converters import get_converters
from django.utils.module_loading import autodiscover_modules

from .pubsub import pubsubs

if TYPE_CHECKING:
	# Only for type hints: importing auth's models at runtime would require
	# django.contrib.auth (and contenttypes) in INSTALLED_APPS.
	from django.contrib.auth.base_user import AbstractBaseUser
	from django.contrib.auth.models import AnonymousUser

type User = AbstractBaseUser | AnonymousUser

PARAMETER = re.compile(r"<(?:(?P<converter>[^>:]+):)?(?P<name>[^>]+)>")


class TopicPattern:
	"""Match topic names against ``"chat:<int:room_id>"``-style patterns."""

	def __init__(self, pattern: str) -> None:
		self.pattern = pattern
		self.converters: dict[str, Any] = {}
		parts = ["^"]
		position = 0
		available = get_converters()
		for match in PARAMETER.finditer(pattern):
			parts.append(re.escape(pattern[position : match.start()]))
			converter_name = match["converter"] or "str"
			name = match["name"]
			if not name.isidentifier():
				raise ImproperlyConfigured(
					f"{name!r} in {pattern!r} is not a valid name."
				)
			try:
				converter = available[converter_name]
			except KeyError:
				raise ImproperlyConfigured(
					f"Unknown converter {converter_name!r} in topic pattern {pattern!r}."
				) from None
			self.converters[name] = converter
			parts.append(f"(?P<{name}>{converter.regex})")
			position = match.end()
		parts.append(re.escape(pattern[position:]) + "$")
		self.regex = re.compile("".join(parts))

	def match(self, topic: str) -> dict[str, Any] | None:
		found = self.regex.match(topic)
		if found is None:
			return None
		params = {}
		for name, value in found.groupdict().items():
			try:
				params[name] = self.converters[name].to_python(value)
			except ValueError:
				return None
		return params


class Topic:
	"""
	Base class for topics. Override the hooks you need.

	Secure by default: ``authorize()`` refuses everyone and ``receive()``
	refuses client messages until you override them.
	"""

	pattern: ClassVar[str]
	# PUBSUB alias that carries this topic's messages.
	pubsub: ClassVar[str] = "default"
	# Track who is subscribed and tell subscribers about joins and leaves.
	presence: ClassVar[bool] = False
	# Let reconnecting clients recover missed messages (if the backend can).
	history: ClassVar[bool] = True

	async def authorize(self, user: User, topic: str, params: dict[str, Any]) -> bool:
		"""May ``user`` subscribe to ``topic``? ``params`` come from the pattern."""
		return False

	async def receive(
		self, user: User, topic: str, params: dict[str, Any], data: Any
	) -> Any:
		"""
		A subscribed client published ``data``. The return value is sent back
		in the reply. Raise PermissionDenied to refuse it.
		"""
		raise PermissionDenied("This topic does not accept messages from clients.")

	def presence_key(self, user: User) -> str:
		"""Groups a user's connections (tabs, devices) in the presence list."""
		return str(user.pk) if user.is_authenticated else "anonymous"

	async def presence_meta(self, user: User, request: HttpRequest) -> dict[str, Any]:
		"""Public data shown to other subscribers for this connection."""
		return {"username": user.get_username()} if user.is_authenticated else {}

	async def broadcast(self, topic: str, data: Any) -> str | None:
		"""Publish ``data`` to every subscriber of ``topic``."""
		return await pubsubs[self.pubsub].apublish(topic, data)


class TopicRegistry:
	def __init__(self) -> None:
		self._topics: list[tuple[TopicPattern, type[Topic]]] = []

	def register[T: type[Topic]](self, topic_class: T) -> T:
		pattern = getattr(topic_class, "pattern", None)
		if not isinstance(pattern, str) or not pattern:
			raise ImproperlyConfigured(f"{topic_class.__qualname__} needs a 'pattern'.")
		self._topics.append((TopicPattern(pattern), topic_class))
		return topic_class

	def resolve(self, topic: str) -> tuple[Topic, dict[str, Any]] | None:
		"""The first registered topic whose pattern matches, and its params."""
		for pattern, topic_class in self._topics:
			params = pattern.match(topic)
			if params is not None:
				return topic_class(), params
		return None

	def unregister(self, topic_class: type[Topic]) -> None:
		self._topics = [(p, c) for p, c in self._topics if c is not topic_class]


registry = TopicRegistry()
register = registry.register


def autodiscover() -> None:
	"""Import the ``realtime`` module of every installed app."""
	autodiscover_modules("realtime")
