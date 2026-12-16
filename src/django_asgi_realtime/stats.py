"""
Process-wide counters, cheap enough to update on every message::

    from django_asgi_realtime.stats import get_stats

    get_stats()
    # {"connections": 3, "connections_opened": 10, "connections_closed": 7,
    #  "messages_received": 120, "messages_sent": 450,
    #  "limits_exceeded": {"message_rate": 1}, "subscriptions_overflowed": 0}

Each server process has its own: export them from each one (a Prometheus
collector, a periodic log line) and add them up in the monitoring system.
"""

from collections import Counter
from dataclasses import dataclass, field
from typing import Any


@dataclass
class Counters:
	connections_opened: int = 0
	connections_closed: int = 0
	messages_received: int = 0
	messages_sent: int = 0
	limits_exceeded: Counter[str] = field(default_factory=Counter)
	subscriptions_overflowed: int = 0


counters = Counters()


def get_stats() -> dict[str, Any]:
	"""A snapshot of this process's counters. ``connections`` are open now."""
	return {
		"connections": counters.connections_opened - counters.connections_closed,
		"connections_opened": counters.connections_opened,
		"connections_closed": counters.connections_closed,
		"messages_received": counters.messages_received,
		"messages_sent": counters.messages_sent,
		"limits_exceeded": dict(counters.limits_exceeded),
		"subscriptions_overflowed": counters.subscriptions_overflowed,
	}
