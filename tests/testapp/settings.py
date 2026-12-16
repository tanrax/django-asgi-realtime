"""Settings for the test project used by the suite and the examples."""

import json
import os
from pathlib import Path
from urllib.parse import urlsplit

BASE_DIR = Path(__file__).resolve().parent

SECRET_KEY = "django-asgi-realtime-tests-not-secret"
DEBUG = True
ALLOWED_HOSTS = ["testserver", "localhost", "127.0.0.1"]

INSTALLED_APPS = [
	"django_asgi_realtime",
	"django.contrib.auth",
	"django.contrib.contenttypes",
	"django.contrib.sessions",
	"django.contrib.staticfiles",
	"testapp",
]

MIDDLEWARE = [
	"django.middleware.security.SecurityMiddleware",
	"django.contrib.sessions.middleware.SessionMiddleware",
	"django.middleware.common.CommonMiddleware",
	"django.middleware.csrf.CsrfViewMiddleware",
	"django.contrib.auth.middleware.AuthenticationMiddleware",
]

ROOT_URLCONF = "testapp.urls"

DATABASES = {
	"default": {
		"ENGINE": "django.db.backends.sqlite3",
		"NAME": os.environ.get("SQLITE_PATH", BASE_DIR / "db.sqlite3"),
	},
}

# A real PostgreSQL server for the tests about database connections that a
# websocket keeps for a long time (the first of POSTGRES_URLS).
if postgres_url := os.environ.get("POSTGRES_URLS", "").split(",")[0]:
	parts = urlsplit(postgres_url)
	DATABASES["postgres"] = {
		"ENGINE": "django.db.backends.postgresql",
		"NAME": parts.path.lstrip("/"),
		"USER": parts.username,
		"PASSWORD": parts.password,
		"HOST": parts.hostname,
		"PORT": parts.port,
		"TEST": {"DEPENDENCIES": []},
	}

USE_TZ = True

PUBSUB = {
	"default": {"BACKEND": "django_asgi_realtime.pubsub.backends.memory.MemoryPubSub"},
}
# The end-to-end tests pick the backend from the environment.
if pubsub_json := os.environ.get("PUBSUB_JSON"):
	PUBSUB = {"default": json.loads(pubsub_json)}
STATIC_URL = "static/"
