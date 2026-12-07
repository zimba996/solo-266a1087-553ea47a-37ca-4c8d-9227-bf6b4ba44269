#!/usr/bin/env bash
# Orchestrate the backlog demo end to end.
#
# Starts the service with the short-retention compose profile, seeds an
# expired-report backlog into the same SQLite volume, then runs the API demo.
# Requires Docker Compose v2 and a reachable Docker daemon.
set -euo pipefail

cd "$(dirname "$0")"
COMPOSE="docker compose -f docker-compose.yml -f docker-compose.backlog.yml"

$COMPOSE up --build -d
trap '$COMPOSE down' EXIT

# Wait for readiness.
for _ in $(seq 1 30); do
  if curl -sf http://localhost:8000/healthz >/dev/null 2>&1; then break; fi
  sleep 1
done

$COMPOSE run --rm --entrypoint python clearance examples/seed_backlog.py --rows 40
python3 examples/backlog_demo.py http://localhost:8000
