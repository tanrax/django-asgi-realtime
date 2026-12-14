from django.apps import AppConfig


class RealtimeConfig(AppConfig):
	name = "django_asgi_realtime"
	verbose_name = "Realtime"
	default_auto_field = "django.db.models.BigAutoField"

	def ready(self) -> None:
		from .topics import autodiscover

		autodiscover()
