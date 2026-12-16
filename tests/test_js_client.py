"""Phase 6: realtime.js against a real server (needs Node.js 22+)."""

import json
import shutil
import subprocess
from pathlib import Path

import pytest

from servers import running_server

pytestmark = [
	pytest.mark.servers,
	pytest.mark.skipif(shutil.which("node") is None, reason="Node.js is not installed"),
]

SCRIPT = Path(__file__).parent / "js" / "e2e.mjs"


def test_js_client_end_to_end():
	# Given
	with running_server("uvicorn-websockets") as port:
		# When
		completed = subprocess.run(
			["node", str(SCRIPT), f"ws://127.0.0.1:{port}/realtime/"],
			capture_output=True,
			text=True,
			timeout=30,
		)

	# Then
	assert completed.returncode == 0, completed.stderr
	result = json.loads(completed.stdout.strip().splitlines()[-1])
	assert result["presence"] == [["anonymous", 2]]
	assert result["messages"] == ["one", "two", "three"]
	assert result["rejoin"] == {"recovered": 1, "complete": True}
	assert result["since"] == {"recovered": 2, "complete": True}
	assert result["sinceMessages"] == ["two", "three"]
	assert result["gaps"] == [{"recovered": 0, "complete": False}]
	assert result["afterGap"] == ["live"]
	assert result["chat:private"] == "unauthorized"
	assert result["nope:1"] == "unknown topic"
	assert result["notSubscribed"] == "not subscribed"
