from django.http import HttpRequest, HttpResponse
from django.urls import path

from django_asgi_realtime.multiplex import endpoint

from . import consumers, views


async def index(request: HttpRequest) -> HttpResponse:
	return HttpResponse("ok")


urlpatterns = [
	path("", index, name="index"),
	path("ws/echo/", views.echo, name="echo"),
	path("ws/chat/<str:room>/", views.chat, name="chat"),
	path("ws/refuse/", views.refuse),
	path("ws/forbidden/", views.forbidden),
	path("ws/missing/", views.missing),
	path("ws/unauthorized/", views.unauthorized),
	path("ws/crash/", views.crash),
	path("plain/", views.plain),
	path("ws/whoami/", views.whoami),
	path("ws/counter/", views.counter),
	path("ws/busy/", views.busy),
	path("ws/limited/", views.limited),
	path("ws/watched/", views.watched),
	path("ws/ticker/", views.ticker),
	path("ws/broken-task/", views.broken_task),
	path("ws/room/<slug:name>/", views.room),
	path("ws/slow-sync/", views.slow_sync),
	path("ws/database-pid/", views.database_pid),
	path("ws/events/<slug:room>/", consumers.EchoConsumer.as_view()),
	path("ws/json/", consumers.JsonConsumer.as_view()),
	path("ws/news/<slug:section>/", consumers.NewsConsumer.as_view()),
	path("realtime/", endpoint),
]
