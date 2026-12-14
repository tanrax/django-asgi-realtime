"""Phase 2: middleware, sessions, authentication and Origin validation."""

import contextlib

import pytest
from django.conf import settings
from django.contrib.auth import get_user_model
from django.contrib.sessions.backends.db import SessionStore
from django.core.exceptions import ImproperlyConfigured
from django.test import AsyncClient, override_settings

from django_asgi_realtime.handler import RealtimeASGIHandler
from testapp import views
from wsdriver import Rejected, WebSocketSession

pytestmark = pytest.mark.django_db(transaction=True)


@pytest.fixture
async def logged_in_cookie() -> str:
	user = await get_user_model().objects.acreate_user("ada", password="secret")
	client = AsyncClient()
	await client.aforce_login(user)
	return f"{settings.SESSION_COOKIE_NAME}={client.cookies[settings.SESSION_COOKIE_NAME].value}"


async def test_anonymous_user_has_no_username(app):
	# Given
	async with WebSocketSession(app, "/ws/whoami/") as ws:
		# When
		data = await ws.receive_json()

	# Then
	assert data == {"username": None}


async def test_session_cookie_authenticates_the_user(app, logged_in_cookie):
	# Given
	headers = [("cookie", logged_in_cookie)]

	# When
	async with WebSocketSession(app, "/ws/whoami/", headers=headers) as ws:
		data = await ws.receive_json()

	# Then
	assert data == {"username": "ada"}


async def test_session_changes_are_saved_on_disconnect(app, logged_in_cookie):
	# Given
	session_key = logged_in_cookie.split("=", 1)[1]
	async with WebSocketSession(
		app, "/ws/counter/", headers=[("cookie", logged_in_cookie)]
	) as ws:
		# When
		await ws.send_text("incr")
		await ws.receive_json()
		await ws.send_text("incr")
		await ws.receive_json()

	# Then
	assert await SessionStore(session_key).aget("visits") == 2


async def test_session_can_be_saved_while_connected(app, logged_in_cookie):
	# Given
	session_key = logged_in_cookie.split("=", 1)[1]
	async with WebSocketSession(
		app, "/ws/counter/", headers=[("cookie", logged_in_cookie)]
	) as ws:
		await ws.send_text("incr")
		await ws.receive_json()

		# When
		await ws.send_text("save")
		await ws.receive_json()

		# Then
		assert await SessionStore(session_key).aget("visits") == 1


async def test_middleware_wraps_the_whole_connection():
	# Given
	views.events.clear()
	with override_settings(MIDDLEWARE=["testapp.middleware.record_middleware"]):
		app = RealtimeASGIHandler()

	# When
	async with WebSocketSession(app, "/ws/echo/") as ws:
		await ws.send_text("hi")
		await ws.receive()

	# Then
	assert views.events == [
		"request:/ws/echo/:True",
		"echo-ended:1000",
		"response:101",
	]


async def test_login_required_middleware_rejects_anonymous_users():
	# Given
	middleware = [
		*settings.MIDDLEWARE,
		"django.contrib.auth.middleware.LoginRequiredMiddleware",
	]
	with override_settings(MIDDLEWARE=middleware):
		app = RealtimeASGIHandler()

	# When
	with pytest.raises(Rejected) as rejected:
		async with WebSocketSession(app, "/ws/whoami/"):
			pass

	# Then
	assert rejected.value.status == 302
	assert rejected.value.headers["location"].startswith(settings.LOGIN_URL)


@pytest.mark.parametrize(
	"path, status, headers, body",
	[
		pytest.param("/ws/refuse/", 403, {}, b"", id="close-before-accept"),
		pytest.param("/ws/forbidden/", 403, {}, None, id="permission-denied"),
		pytest.param("/ws/missing/", 404, {}, None, id="http404"),
		pytest.param(
			"/ws/unauthorized/",
			401,
			{"www-authenticate": "Bearer"},
			b"Log in first",
			id="reject",
		),
	],
)
async def test_views_refuse_the_handshake_with_an_http_response(
	app, path, status, headers, body
):
	# Given / When
	with pytest.raises(Rejected) as rejected:
		async with WebSocketSession(app, path):
			pass

	# Then
	assert rejected.value.status == status
	assert headers.items() <= rejected.value.headers.items()
	if body is not None:
		assert rejected.value.body == body


@pytest.mark.parametrize(
	"origin, overrides, allowed",
	[
		pytest.param("http://testserver", {}, True, id="same-origin"),
		pytest.param(None, {}, True, id="missing-origin-non-browser"),
		pytest.param("https://evil.example", {}, False, id="foreign-origin"),
		pytest.param("null", {}, False, id="opaque-origin"),
		pytest.param("http://testserver:8000", {}, False, id="different-port"),
		pytest.param(
			"https://app.example.com",
			{"CSRF_TRUSTED_ORIGINS": ["https://app.example.com"]},
			True,
			id="trusted-origin",
		),
		pytest.param(
			"https://eu.example.com",
			{"CSRF_TRUSTED_ORIGINS": ["https://*.example.com"]},
			True,
			id="trusted-wildcard",
		),
		pytest.param(
			"http://eu.example.com",
			{"CSRF_TRUSTED_ORIGINS": ["https://*.example.com"]},
			False,
			id="trusted-wildcard-wrong-scheme",
		),
		pytest.param(
			None,
			{"REALTIME": {"ALLOW_MISSING_ORIGIN": False}},
			False,
			id="missing-origin-forbidden",
		),
		pytest.param(
			"https://evil.example",
			{"REALTIME": {"CHECK_ORIGIN": False}},
			True,
			id="check-disabled",
		),
	],
)
async def test_origin_validation(app, origin, overrides, allowed):
	# Given
	headers = [("origin", origin)] if origin else []

	# When
	with override_settings(**overrides):
		try:
			async with WebSocketSession(app, "/ws/echo/", headers=headers):
				accepted = True
		except Rejected as rejected:
			accepted = False
			assert rejected.status == 403

	# Then
	assert accepted is allowed


async def test_host_outside_allowed_hosts_is_rejected(app):
	# Given
	session = WebSocketSession(app, "/ws/echo/")
	session.scope["headers"] = [(b"host", b"evil.example")]

	# When
	with pytest.raises(Rejected) as rejected:
		async with session:
			pass

	# Then
	assert rejected.value.status == 400


def test_sync_only_middleware_is_refused_at_startup():
	# Given: middleware that would hold a thread for every connection.
	middleware = [*settings.MIDDLEWARE, "testapp.middleware.SyncOnlyMiddleware"]

	# When / Then
	with (
		override_settings(MIDDLEWARE=middleware),
		pytest.raises(ImproperlyConfigured, match="SyncOnlyMiddleware"),
	):
		RealtimeASGIHandler()


async def test_realtime_middleware_setting_chooses_the_websocket_chain():
	# Given: the project keeps a sync-only middleware for HTTP only.
	views.events.clear()
	project = [*settings.MIDDLEWARE, "testapp.middleware.SyncOnlyMiddleware"]
	websocket_chain = ["testapp.middleware.record_middleware"]
	with override_settings(
		MIDDLEWARE=project, REALTIME={"MIDDLEWARE": websocket_chain}
	):
		app = RealtimeASGIHandler()

	# When
	async with WebSocketSession(app, "/ws/echo/") as ws:
		await ws.send_text("hi")
		await ws.receive()

	# Then
	assert views.events[0] == "request:/ws/echo/:True"
	assert project[:-1] == settings.MIDDLEWARE  # restored after loading


async def test_many_connections_with_the_default_chain_do_not_queue():
	# Given: one thread for all sync code, the project's async-capable chain.
	with override_settings(REALTIME={"THREAD_POOL_SIZE": 1}):
		app = RealtimeASGIHandler()

	# When
	async with contextlib.AsyncExitStack() as stack:
		sessions = [
			await stack.enter_async_context(
				WebSocketSession(app, "/ws/echo/", timeout=2)
			)
			for _ in range(20)
		]

	# Then
	assert len(sessions) == 20
