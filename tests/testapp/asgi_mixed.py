"""django-asgi-realtime first; websocket URLs without a view go to Channels."""

import os

import django

os.environ.setdefault("DJANGO_SETTINGS_MODULE", "testapp.settings")
django.setup(set_prefix=False)

from channels.routing import URLRouter  # noqa: E402
from django.urls import path  # noqa: E402

from django_asgi_realtime.asgi import get_asgi_application  # noqa: E402
from testapp.legacy import LegacyConsumer  # noqa: E402

application = get_asgi_application(
	websocket_fallback=URLRouter([path("ws/legacy/", LegacyConsumer.as_asgi())])
)
