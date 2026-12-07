#!/usr/bin/env python3
"""Seed an expired-report backlog straight into the SQLite volume.

This is a demo helper, not an API client: it mimics a service that has been
down for a long time and re-attaches its old database, leaving a large set of
reports that are already past retention and waiting for the background
sweeper to delete them in bounded batches.

Run it inside the compose network against the mounted volume::

    docker compose -f docker-compose.yml -f docker-compose.backlog.yml \
        run --rm --entrypoint python clearance examples/seed_backlog.py

Optional arguments: ``--rows N`` (default 40) and ``--db PATH``.
"""

from __future__ import annotations

import argparse
import sqlite3
from datetime import datetime, timedelta, timezone


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", default="/data/clearance.db")
    parser.add_argument("--rows", type=int, default=40)
    args = parser.parse_args()

    now = datetime.now(timezone.utc).replace(second=0, microsecond=0)
    # Every seeded minute is well outside the six-minute demo retention.
    oldest = now - timedelta(minutes=30)

    connection = sqlite3.connect(args.db, timeout=10)
    try:
        connection.execute("PRAGMA busy_timeout = 5000")
        connection.execute("BEGIN IMMEDIATE")
        inserted = 0
        for index in range(args.rows):
            minute = int((oldest - timedelta(minutes=index)).timestamp())
            gateway = "gateway-a" if index % 2 == 0 else "gateway-b"
            connection.execute(
                "INSERT OR REPLACE INTO reports "
                "(gateway_id, minute_start, revision, request_count, "
                "error_count, received_at) VALUES (?, ?, 1, 100, 1, ?)",
                (gateway, minute, now.isoformat()),
            )
            inserted += 1
        connection.commit()
        remaining = connection.execute(
            "SELECT COUNT(*) FROM reports"
        ).fetchone()[0]
    finally:
        connection.close()

    print(
        f"seeded {inserted} expired reports into {args.db}; "
        f"total report rows now: {remaining}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
