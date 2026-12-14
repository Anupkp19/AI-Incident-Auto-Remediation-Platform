#!/usr/bin/env python3
"""Fire the same alert N times, as a cascading failure would, and show the Redis dedup window.

    python3 scripts/alert_storm.py [--source pagerduty] [--count 20] [--url http://localhost:8001]

Every repeat has the same environment + service + condition, so ingestion deduplicates it
in Redis (`dedup:<fingerprint>`) and the orchestrator adds it to the one open incident.
Standard library only, so it runs on the host without the project's virtualenv.
"""

from __future__ import annotations

import argparse
import json
import sys
import urllib.request
from pathlib import Path

SAMPLES = Path(__file__).resolve().parent / "samples"


def post(url: str, payload: dict) -> dict:
    req = urllib.request.Request(url, data=json.dumps(payload).encode(), method="POST",  # noqa: S310 - http(s) checked in main
                                 headers={"content-type": "application/json"})
    with urllib.request.urlopen(req, timeout=10) as resp:  # noqa: S310
        return json.load(resp)


def get(url: str) -> dict:
    with urllib.request.urlopen(url, timeout=10) as resp:  # noqa: S310
        return json.load(resp)


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--source", default="pagerduty", help="sample payload in scripts/samples/<source>.json")
    ap.add_argument("--count", type=int, default=20)
    ap.add_argument("--url", default="http://localhost:8001", help="ingestion base URL")
    args = ap.parse_args()
    if not args.url.startswith(("http://", "https://")):
        ap.error("--url must start with http:// or https://")

    payload = json.loads((SAMPLES / f"{args.source}.json").read_text())
    statuses: dict[str, int] = {}
    last: dict = {}
    for _ in range(args.count):
        for last in post(f"{args.url}/v1/alerts/{args.source}", payload)["results"]:
            statuses[last["status"]] = statuses.get(last["status"], 0) + 1
    print(f"fired {args.count} x {args.source} for {last.get('service')}: {statuses}")
    window = get(f"{args.url}/v1/dedup/{last['fingerprint']}")
    print(json.dumps(window, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
