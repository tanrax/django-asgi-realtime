import pytest

from django_asgi_realtime.handler import RealtimeASGIHandler


@pytest.fixture
def app() -> RealtimeASGIHandler:
	return RealtimeASGIHandler()
