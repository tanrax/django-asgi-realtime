"""Phase 5: topic patterns and the registry."""

import subprocess
import sys
import uuid

import pytest
from django.core.exceptions import ImproperlyConfigured

from django_asgi_realtime.topics import Topic, TopicPattern, TopicRegistry, registry
from testapp.realtime import ChatRoom, Counter


@pytest.mark.parametrize(
	"pattern, topic, expected",
	[
		pytest.param("chat:<int:room>", "chat:42", {"room": 42}, id="int"),
		pytest.param("chat:<int:room>", "chat:abc", None, id="int-rejects-text"),
		pytest.param(
			"chat:<slug:room>", "chat:general-1", {"room": "general-1"}, id="slug"
		),
		pytest.param(
			"doc:<uuid:id>",
			f"doc:{uuid.UUID(int=1)}",
			{"id": uuid.UUID(int=1)},
			id="uuid",
		),
		pytest.param("user:<name>", "user:ada", {"name": "ada"}, id="default-str"),
		pytest.param(
			"a:<int:x>:b:<int:y>", "a:1:b:2", {"x": 1, "y": 2}, id="two-params"
		),
		pytest.param("news", "news", {}, id="no-params"),
		pytest.param("news", "news:extra", None, id="no-partial-match"),
		pytest.param("chat.<int:room>", "chatX1", None, id="literals-are-escaped"),
	],
)
def test_pattern_matching(pattern, topic, expected):
	# Given
	compiled = TopicPattern(pattern)

	# When
	params = compiled.match(topic)

	# Then
	assert params == expected


@pytest.mark.parametrize(
	"pattern",
	[
		pytest.param("chat:<nope:room>", id="unknown-converter"),
		pytest.param("chat:<int:1room>", id="invalid-name"),
	],
)
def test_invalid_patterns_fail_loudly(pattern):
	# Given / When / Then
	with pytest.raises(ImproperlyConfigured):
		TopicPattern(pattern)


def test_realtime_modules_are_autodiscovered():
	# Given / When
	resolved = registry.resolve("chat:lobby")

	# Then
	assert resolved is not None
	assert isinstance(resolved[0], ChatRoom)
	assert resolved[1] == {"room": "lobby"}


def test_registry_returns_none_for_unknown_topics():
	# Given / When / Then
	assert registry.resolve("unknown:1") is None
	assert isinstance(registry.resolve("counter:7")[0], Counter)


def test_topics_need_a_pattern():
	# Given
	local = TopicRegistry()

	class Nameless(Topic):
		pass

	# When / Then
	with pytest.raises(ImproperlyConfigured):
		local.register(Nameless)


async def test_topics_refuse_everything_by_default():
	# Given
	topic = Topic()

	# When
	allowed = await topic.authorize(None, "x", {})  # type: ignore[arg-type]

	# Then
	assert allowed is False


def test_django_starts_without_the_auth_app():
	# Given: a project without django.contrib.auth (LiveView does not need it).
	code = (
		"import django; from django.conf import settings; "
		"settings.configure(INSTALLED_APPS=['django_asgi_realtime']); django.setup(); "
		"import django_asgi_realtime.multiplex, django_asgi_realtime.topics; print('ok')"
	)

	# When
	completed = subprocess.run(
		[sys.executable, "-c", code], capture_output=True, text=True
	)

	# Then
	assert completed.returncode == 0, completed.stderr
	assert completed.stdout.strip() == "ok"
