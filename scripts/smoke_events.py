#!/usr/bin/env python3
"""Read the events a `just smoke` run left on the four queues and check them against the fixture.

Talks to the RabbitMQ management API of the disposable broker `just smoke` started. Prints every
event, one JSON object per line under its type, and exits 1 if a queue holds anything other than
the contract's expected events plus exactly one `extraction_complete` for the fixture's version.
"""

from __future__ import annotations

import argparse
import base64
import json
import sys
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
CONTRACT = ROOT / "contracts" / "extractor-smoke" / "v1"
VERSION = "20000101"
FROZEN_TIMESTAMP = "2000-01-01T00:00:00Z"

# data type -> expected-events file, as listed in contracts/extractor-smoke/README.md
EXPECTED = {
    "artists": "expected-events-artists.ndjson",
    "labels": "expected-events-labels.ndjson",
    "masters": "expected-events-masters.ndjson",
    "releases": "expected-events.ndjson",
}


def normalize(event: dict) -> dict:
    """Apply the contract's semantic normalizer: freeze `file_complete` timestamps."""
    if event.get("type") == "file_complete":
        return {**event, "timestamp": FROZEN_TIMESTAMP}
    return event


def expected_events(data_type: str, contract: Path = CONTRACT) -> list[dict]:
    lines = (contract / EXPECTED[data_type]).read_text(encoding="utf-8").splitlines()
    return [json.loads(line) for line in lines if line.strip()]


def problems(data_type: str, observed: list[dict], expected: list[dict]) -> list[str]:
    """Return what is wrong with a queue's events; empty when it holds the right ones."""
    completions = [e for e in observed if e.get("type") == "extraction_complete"]
    data = [normalize(e) for e in observed if e.get("type") != "extraction_complete"]
    found = []
    if data != expected:
        found.append(f"{data_type}: expected {len(expected)} data/file_complete events, found {len(data)} that differ")
    if len(completions) != 1:
        found.append(f"{data_type}: expected exactly one extraction_complete, found {len(completions)}")
    elif completions[0].get("version") != VERSION:
        found.append(f"{data_type}: extraction_complete version {completions[0].get('version')!r}, expected {VERSION!r}")
    return found


def drain(base_url: str, queue: str, auth: str) -> list[dict]:
    """Take every message off a queue through the management API."""
    body = json.dumps({"count": 1000, "ackmode": "ack_requeue_false", "encoding": "auto"}).encode()
    request = urllib.request.Request(
        f"{base_url}/api/queues/%2F/{queue}/get",
        data=body,
        method="POST",
        headers={"Authorization": f"Basic {auth}", "Content-Type": "application/json"},
    )
    with urllib.request.urlopen(request, timeout=30) as response:
        return [json.loads(message["payload"]) for message in json.load(response)]


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", required=True, help="management API base URL, e.g. http://127.0.0.1:15672")
    parser.add_argument("--user", default="groovemap")
    parser.add_argument("--password", default="groovemap")
    parser.add_argument("--queue-prefix", default="groovemap-discogs", help="queue for a type is <prefix>-<type>")
    args = parser.parse_args()
    auth = base64.b64encode(f"{args.user}:{args.password}".encode()).decode()

    failures: list[str] = []
    for data_type in EXPECTED:
        observed = drain(args.url, f"{args.queue_prefix}-{data_type}", auth)
        print(f"== {data_type}: {len(observed)} events")
        for event in observed:
            print(json.dumps(event, sort_keys=True))
        failures += problems(data_type, observed, expected_events(data_type))
    for failure in failures:
        print(f"smoke FAILED: {failure}", file=sys.stderr)
    if not failures:
        print("smoke OK: all four queues hold the fixture's events and one extraction_complete each")
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
