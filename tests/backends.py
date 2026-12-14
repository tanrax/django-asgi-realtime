"""Backend configurations for the pub/sub contract tests."""

import os
import tempfile
import uuid
from typing import Any

import pytest

REDIS_URL = os.environ.get("REDIS_URL")
POSTGRES_URLS = [url for url in os.environ.get("POSTGRES_URLS", "").split(",") if url]

MEMORY = "django_asgi_realtime.pubsub.backends.memory.MemoryPubSub"
DATABASE = "django_asgi_realtime.pubsub.backends.database.DatabasePubSub"
REDIS = "django_asgi_realtime.pubsub.backends.redis.RedisPubSub"
POSTGRES = "django_asgi_realtime.pubsub.backends.postgres.PostgresPubSub"
SQLITE = "django_asgi_realtime.pubsub.backends.sqlite.SQLitePubSub"


def postgres_label(url: str) -> str:
	return f"pg{url.rsplit(':', 1)[1].split('/')[0][-2:]}"


def backend_params() -> list[Any]:
	params = [
		pytest.param({"BACKEND": MEMORY}, id="memory"),
		pytest.param(
			{"BACKEND": DATABASE, "OPTIONS": {"POLL_INTERVAL": 0.01}},
			id="database",
			marks=pytest.mark.django_db(transaction=True),
		),
		pytest.param(
			{"BACKEND": SQLITE, "OPTIONS": {"POLL_INTERVAL": 0.002}}, id="sqlite"
		),
		pytest.param(
			{"BACKEND": REDIS, "LOCATION": REDIS_URL, "OPTIONS": {"HISTORY_SIZE": 100}},
			id="redis",
			marks=[
				pytest.mark.redis,
				pytest.mark.skipif(not REDIS_URL, reason="REDIS_URL is not set"),
			],
		),
	]
	for url in POSTGRES_URLS or ["postgresql://unset:0/x"]:
		for mode in ("inline", "table"):
			params.append(
				pytest.param(
					{"BACKEND": POSTGRES, "LOCATION": url, "OPTIONS": {"MODE": mode}},
					id=f"{postgres_label(url)}-{mode}",
					marks=[
						pytest.mark.postgres,
						pytest.mark.skipif(
							not POSTGRES_URLS, reason="POSTGRES_URLS is not set"
						),
					],
				)
			)
	return params


def isolate(config: dict[str, Any]) -> dict[str, Any]:
	"""Give each test its own Redis prefix / NOTIFY channel."""
	suffix = uuid.uuid4().hex[:12]
	options = dict(config.get("OPTIONS", {}))
	if config["BACKEND"] == REDIS:
		options["PREFIX"] = f"test-{suffix}:"
	if config["BACKEND"] == POSTGRES:
		options["CHANNEL"] = f"test_{suffix}"
	if config["BACKEND"] == SQLITE and not config.get("LOCATION"):
		directory = tempfile.mkdtemp(prefix="realtime-")
		return {**config, "LOCATION": f"{directory}/pubsub.sqlite3", "OPTIONS": options}
	return {**config, "OPTIONS": options}
