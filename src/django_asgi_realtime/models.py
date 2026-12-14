from django.db import models
from django.db.models.functions import Now


class PubSubMessage(models.Model):
	"""
	Messages stored by the database pub/sub backends.

	The generic database backend polls this table (like Rails' Solid Cable).
	The PostgreSQL backend uses the same table for messages that do not fit
	in a NOTIFY payload, and for every message in "table" mode.
	"""

	topic = models.CharField(max_length=255)
	payload = models.TextField()
	created_at = models.DateTimeField(db_default=Now(), db_index=True)

	class Meta:
		db_table = "django_asgi_realtime_message"
		indexes = [
			models.Index(fields=["topic", "id"], name="django_asgi_realtime_topic_id")
		]

	def __str__(self) -> str:
		return f"{self.topic}#{self.pk}"
