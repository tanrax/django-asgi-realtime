"""
``runserver`` that serves websockets: Uvicorn under Django's autoreloader.

Put ``django_asgi_realtime`` before ``django.contrib.staticfiles`` (and before
``daphne``, if both are installed) in INSTALLED_APPS so this command wins.
Without Uvicorn installed it falls back to Django's WSGI development server.
"""

import errno
import importlib.util
import os
import sys
from datetime import datetime
from typing import Any

from django.apps import apps
from django.conf import settings
from django.core.management.base import CommandParser
from django.db import connections
from django.utils import autoreload
from django.utils.module_loading import import_string

if apps.is_installed("django.contrib.staticfiles"):
	from django.contrib.staticfiles.management.commands.runserver import (
		Command as BaseRunserver,
	)
else:
	from django.core.management.commands.runserver import Command as BaseRunserver


class Command(BaseRunserver):
	help = "Starts a development server with websocket support (Uvicorn)."

	def add_arguments(self, parser: CommandParser) -> None:
		super().add_arguments(parser)
		parser.add_argument(
			"--wsgi",
			action="store_true",
			help="Use Django's WSGI development server (no websockets).",
		)

	def inner_run(self, *args: Any, **options: Any) -> None:
		if options["wsgi"] or importlib.util.find_spec("uvicorn") is None:
			if not options["wsgi"]:
				self.stderr.write(
					self.style.WARNING(
						"Uvicorn is not installed: websockets are disabled."
					)
				)
			super().inner_run(*args, **options)
			return

		import uvicorn

		autoreload.raise_last_exception()
		if not options["skip_checks"]:
			self.stdout.write("Performing system checks...\n\n")
			check_kwargs = super().get_check_kwargs(options)
			check_kwargs["display_num_errors"] = True
			self.check(**check_kwargs)
		self.check_migrations()
		for conn in connections.all(initialized_only=True):
			conn.close()

		config = uvicorn.Config(
			self.get_asgi_application(options),
			host=self.addr,
			port=int(self.port),
			lifespan="on",
			log_level="info",
			# permessage-deflate keeps a zlib context per connection: several
			# times the memory of an idle connection. Off, as in production.
			ws_per_message_deflate=False,
		)
		server = uvicorn.Server(config)
		self.print_banner()
		try:
			server.run()
		except OSError as error:
			messages = {
				errno.EACCES: "You don't have permission to access that port.",
				errno.EADDRINUSE: "That port is already in use.",
				errno.EADDRNOTAVAIL: "That IP address can't be assigned to.",
			}
			self.stderr.write(f"Error: {messages.get(error.errno, error)}")
			os._exit(1)

	def get_asgi_application(self, options: dict[str, Any]) -> Any:
		path = getattr(settings, "ASGI_APPLICATION", None)
		if path:
			application = import_string(path)
		else:
			from django_asgi_realtime.asgi import get_asgi_application

			application = get_asgi_application()
		use_static = options.get("use_static_handler", False) and (
			settings.DEBUG or options.get("insecure_serving", False)
		)
		if use_static and apps.is_installed("django.contrib.staticfiles"):
			from django.contrib.staticfiles.handlers import ASGIStaticFilesHandler

			application = ASGIStaticFilesHandler(application)
		return application

	def print_banner(self) -> None:
		quit_command = "CTRL-BREAK" if sys.platform == "win32" else "CONTROL-C"
		address = f"[{self.addr}]" if self._raw_ipv6 else self.addr
		now = datetime.now().strftime("%B %d, %Y - %X")
		self.stdout.write(
			f"{now}\n"
			f"Django version {self.get_version()}, using settings {settings.SETTINGS_MODULE!r}\n"
			f"Starting ASGI development server (Uvicorn, with websockets) at "
			f"http://{address}:{self.port}/\n"
			f"Quit the server with {quit_command}."
		)
