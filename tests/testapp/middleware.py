from collections.abc import Awaitable, Callable

from django.http import HttpRequest, HttpResponseBase
from django.utils.decorators import sync_and_async_middleware

from .views import events


@sync_and_async_middleware
def record_middleware(
	get_response: Callable[[HttpRequest], Awaitable[HttpResponseBase]],
) -> Callable[[HttpRequest], Awaitable[HttpResponseBase]]:
	"""Async-capable middleware that records what it sees around a view."""

	async def middleware(request: HttpRequest) -> HttpResponseBase:
		events.append(f"request:{request.path}:{hasattr(request, 'websocket')}")
		response = await get_response(request)
		events.append(f"response:{response.status_code}")
		return response

	return middleware


class SyncOnlyMiddleware:
	"""Old-style middleware: synchronous only (no async_capable)."""

	def __init__(self, get_response):
		self.get_response = get_response

	def __call__(self, request):
		return self.get_response(request)
