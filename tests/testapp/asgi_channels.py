"""Channels first (ProtocolTypeRouter); django-asgi-realtime as a catch-all."""

import os

import django

os.environ.setdefault("DJANGO_SETTINGS_MODULE", "testapp.settings")
django.setup(set_prefix=False)

from channels.routing import ProtocolTypeRouter, URLRouter  # noqa: E402
from django.urls import path, re_path  # noqa: E402

from django_asgi_realtime.asgi import get_asgi_application  # noqa: E402
from testapp.legacy import LegacyConsumer  # noqa: E402

realtime = get_asgi_application()

application = ProtocolTypeRouter(
	{
		"http": realtime,
		"lifespan": realtime,
		"websocket": URLRouter(
			[
				path("ws/legacy/", LegacyConsumer.as_asgi()),
				re_path(r"", realtime),
			]
		),
	}
)
