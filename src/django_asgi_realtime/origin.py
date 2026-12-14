"""Cross-Site WebSocket Hijacking protection through the Origin header."""

from urllib.parse import urlsplit

from django.conf import settings
from django.http import HttpRequest
from django.utils.http import is_same_domain

from .conf import realtime_setting


def is_origin_allowed(request: HttpRequest) -> bool:
	"""
	Apply the same rules as CsrfViewMiddleware._origin_verified().

	Browsers do not apply the same-origin policy to WebSockets and send the
	session cookie with the handshake, so the Origin check is the CSRF
	protection of a websocket view. ``request.get_host()`` validates the Host
	header against ALLOWED_HOSTS and raises DisallowedHost otherwise.
	"""
	if not realtime_setting("CHECK_ORIGIN"):
		return True
	origin = request.META.get("HTTP_ORIGIN")
	if origin is None:
		return bool(realtime_setting("ALLOW_MISSING_ORIGIN"))
	if origin == "null":
		return False
	good_origin = "{}://{}".format(
		"https" if request.is_secure() else "http", request.get_host()
	)
	if origin == good_origin:
		return True
	trusted = settings.CSRF_TRUSTED_ORIGINS
	if origin in trusted:
		return True
	try:
		parsed = urlsplit(origin)
	except ValueError:
		return False
	if not parsed.scheme or not parsed.netloc:
		return False
	for trusted_origin in trusted:
		if "*" not in trusted_origin:
			continue
		trusted_parts = urlsplit(trusted_origin)
		if trusted_parts.scheme == parsed.scheme and is_same_domain(
			parsed.netloc, trusted_parts.netloc.lstrip("*")
		):
			return True
	return False
