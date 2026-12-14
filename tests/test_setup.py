"""Phase 0: the toolchain works and Django serves plain HTTP over ASGI."""

import django
from django.test import AsyncClient


def test_django_version_is_6_or_newer():
	# Given
	major = django.VERSION[0]

	# When / Then
	assert major >= 6


async def test_http_still_works_over_asgi():
	# Given
	client = AsyncClient()

	# When
	response = await client.get("/")

	# Then
	assert response.status_code == 200
	assert response.content == b"ok"
