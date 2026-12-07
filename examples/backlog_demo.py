#!/usr/bin/env python3
"""Runnable API demo: cleanup backlog does not block reports or CI signing.

Designed against the short-retention compose profile::

    docker compose -f docker-compose.yml -f docker-compose.backlog.yml up --build -d
    docker compose -f docker-compose.yml -f docker-compose.backlog.yml \
        run --rm --entrypoint python clearance examples/seed_backlog.py --rows 40
    python examples/backlog_demo.py [BASE_URL]

What it demonstrates, in order:

1. The pruner status endpoint shows an expired backlog that is still draining
   in batches of five (cleanup is asynchronous and bounded).
2. Fresh gateway reports are accepted immediately -- the write path never
   waits for the backlog drain.
3. An expired *late* report is explicitly rejected with ``report_expired``.
4. CI gets a signed credential for the fixed five-minute window while the
   backlog is still present.
5. The credential is replayed, looked up and verified normally.
6. Polling the pruner shows the remaining backlog shrinking to zero.

Only the Python standard library is required.
"""

from __future__ import annotations

import json
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone

BASE_URL = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8000"
RELEASE_ID = "backlog-demo-release"
GATEWAYS = ("gateway-a", "gateway-b")


def call(method: str, path: str, body: dict | None = None) -> tuple[int, dict]:
    data = json.dumps(body).encode() if body is not None else None
    request = urllib.request.Request(
        f"{BASE_URL}{path}",
        data=data,
        method=method,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(request) as response:
            return response.status, json.loads(response.read())
    except urllib.error.HTTPError as exc:
        return exc.code, json.loads(exc.read())


def minute_str(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:00Z")


def main() -> int:
    print(f"# service: {BASE_URL}")
    status, health = call("GET", "/healthz")
    print(f"GET /healthz -> {status} {health}")
    if status != 200:
        print("Service is not healthy; start it with the backlog compose profile first.")
        return 1

    # 1. Backlog is still draining while the API is fully available.
    status, pruner = call("GET", "/api/v1/maintenance/pruner")
    print(
        f"\nGET /api/v1/maintenance/pruner -> {status} "
        f"running={pruner['running']} batch_size={pruner['batch_size']} "
        f"expired_remaining={pruner['expired_remaining']} "
        f"rows_deleted={pruner['rows_deleted']}"
    )
    if pruner["expired_remaining"] == 0:
        print(
            "note: no backlog right now (seed one with examples/seed_backlog.py); "
            "the rest of the flow still runs."
        )

    # 2. Fresh reports for the five most recent complete minutes are accepted
    #    immediately even while expired rows are queued for deletion.
    current = datetime.now(timezone.utc).replace(second=0, microsecond=0)
    window = [current - timedelta(minutes=offset) for offset in range(5, 0, -1)]
    for gateway in GATEWAYS:
        for dt in window:
            status, body = call(
                "POST",
                "/api/v1/reports",
                {
                    "gateway_id": gateway,
                    "minute": minute_str(dt),
                    "revision": 1,
                    "requests": 1000,
                    "errors5xx": 10,
                },
            )
            print(
                f"POST /api/v1/reports {gateway} {minute_str(dt)} -> {status} "
                f"accepted={body.get('accepted')}"
            )

    # 3. An expired late report is refused explicitly. Under the demo profile
    #    retention is six minutes, so anything older than that is rejected
    #    even though matching rows may still be physically in the table.
    expired = current - timedelta(minutes=30)
    status, body = call(
        "POST",
        "/api/v1/reports",
        {
            "gateway_id": "gateway-a",
            "minute": minute_str(expired),
            "revision": 9,
            "requests": 1000,
            "errors5xx": 0,
        },
    )
    print(
        f"\nPOST /api/v1/reports expired late report -> {status} "
        f"error={body['detail']['error']} detail={body['detail']['detail']}"
    )
    assert status == 422 and body["detail"]["error"] == "report_expired"

    # 4. CI signs against the fixed window without waiting for the drain.
    status, body = call(
        "POST", "/api/v1/clearances", {"release_id": RELEASE_ID, "wait_seconds": 30}
    )
    print(f"\nPOST /api/v1/clearances -> {status} outcome={body['outcome']}")
    if status not in (200, 201):
        print(json.dumps(body, indent=2))
        return 1
    credential = body["credential"]
    print(
        f"  window={body['window']['start']}..{body['window']['end']} "
        f"credential={credential[:19]}... ratio={body['error_ratio']}"
    )

    # 5. Issued credentials keep working: replay, lookup and verify.
    status, replay = call("POST", "/api/v1/clearances", {"release_id": RELEASE_ID})
    print(f"POST /api/v1/clearances (replay) -> {status} outcome={replay['outcome']}")
    status, lookup = call("GET", f"/api/v1/clearances/{RELEASE_ID}")
    print(f"GET  /api/v1/clearances/{RELEASE_ID} -> {status} granted={lookup['granted']}")
    status, verify = call(
        "POST",
        "/api/v1/credentials/verify",
        {"release_id": RELEASE_ID, "credential": credential},
    )
    print(f"POST /api/v1/credentials/verify -> {status} valid={verify['valid']}")
    assert verify["valid"] is True

    # 6. The sweeper continues on its own until the backlog is gone.
    print("\nWatching the background sweeper drain the remaining backlog...")
    for _ in range(60):
        status, pruner = call("GET", "/api/v1/maintenance/pruner")
        print(
            f"  expired_remaining={pruner['expired_remaining']} "
            f"rows_deleted={pruner['rows_deleted']} failed_batches={pruner['failed_batches']}"
        )
        if pruner["expired_remaining"] == 0:
            print("backlog fully drained; reports and clearance were never blocked.")
            return 0
        time.sleep(1.0)
    print("backlog still draining after the observation window; it will finish in the background.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
