# Release Clearance Service

FastAPI + SQLite service that gates releases: two gateways report per-minute
request and 5xx counts, and CI can only get a release credential once the last
**five complete minutes** are fully reported, contain traffic, and the
**combined** 5xx ratio across both gateways is within the configured limit.

## Rules implemented

- **Window** — on every application the service fixes the five most recent
  *complete* minutes (the current, partial minute is never counted). Late
  reports fill those same slots; waiting cannot slide the window.
- **Completeness** — every `(gateway, minute)` pair in the window must have a
  report, otherwise the application is refused (`missing_reports`).
- **Traffic** — the window must contain at least one request overall
  (`no_requests`).
- **Error budget** — `sum(5xx) / sum(requests)` across **both gateways**
  (aggregate, not per-gateway) must not exceed `MAX_ERROR_RATIO`
  (`error_ratio_exceeded`). Equality passes.
- **Revisions** — reports carry a monotonic `revision`; for each
  `(gateway, minute)` only a strictly higher revision replaces the stored one.
  The credential records exactly the highest revision per gateway/minute
  (sampled inside the same transaction that writes the credential).
- **Waiting** — `wait_seconds` lets CI wait for late reports. A zero wait
  returns immediately with `deferred`; the wait is capped at `MAX_WAIT_SECONDS`
  and ends as `timeout` when the budget is exhausted.
- **Idempotency** — one clearance per `release_id`, first grant wins atomically
  (SQLite `BEGIN IMMEDIATE`), including concurrent applications and multiple
  processes. Retries/replays receive the original credential (`outcome:
  existing`).
- **Persistence** — clearances (credential, window, totals and revisions) live
  in SQLite and are queryable by release id after a restart. The HMAC signing
  key is also stored, so credentials issued before a restart still verify.
- **Credential** — `rc1_<HMAC-SHA256(release_id|issued_at)>`; verify with
  `POST /api/v1/credentials/verify`.
- **Retention cleanup is off the write path** — expired reports are deleted by
  a background sweeper in bounded, independently committed batches. Ingestion
  and CI signing never wait for a backlog to drain (see below).

## Retention and the background sweeper

Expired-report cleanup used to run inside `POST /api/v1/reports`, so a large
backlog could stall gateway ingestion and CI issuance. That coupling is gone:

- **Nothing is deleted in the report write path.** `POST /api/v1/reports` only
  validates and books the report, in one short write transaction.
- **A daemon thread (`ReportPruner`) sweeps every `PRUNE_INTERVAL_SECONDS`**,
  deleting at most `PRUNE_BATCH_SIZE` expired rows per committed batch. It keeps
  running when no reports arrive, because retention is time based.
- **Failures are safe.** A failing batch rolls back entirely, is logged and is
  retried on the next tick. There is no progress table: "what remains" is
  answered by the rows themselves, so a batch failure or a process restart
  simply continues deleting the remaining expired rows after the SQLite volume
  is reattached.
- **Retention is also a read/ingest rule, not just a delete rule.** A late
  report whose minute is already older than `REPORT_RETENTION_HOURS` is
  explicitly rejected with HTTP `422` and error `report_expired`. During a
  clearance wait, minutes that age past retention count as missing reports even
  if the sweeper has not physically deleted them yet; the window stays fixed at
  application time and never slides forward to hunt for newer data.
- **Issued credentials are unaffected.** Clearances are stored separately, so a
  granted credential is still returned by lookup and verifies after its window's
  reports age out or are deleted.

Sweeper status is exposed for operators:

```bash
curl http://localhost:8000/api/v1/maintenance/pruner
# {"enabled":true,"running":true,"retention_hours":24.0,"batch_size":500,
#  "interval_seconds":5.0,"cutoff_minute":...,"cutoff_minute_iso":"...",
#  "expired_remaining":0,"batches_run":12,"rows_deleted":6000,
#  "failed_batches":0,"last_error":null,"last_deleted_at":"..."}
```

## Run with Docker Compose

```bash
docker compose up --build -d
# API docs:   http://localhost:8000/docs
# health:     http://localhost:8000/healthz
```

The database lives in the `clearance-data` volume, so restarts keep decisions.

Configuration (environment variables, all optional):

| Variable | Default | Meaning |
|---|---|---|
| `CLEARANCE_DB_PATH` | `data/clearance.db` | SQLite file |
| `GATEWAY_IDS` | `gateway-a,gateway-b` | exactly two unique gateway ids |
| `WINDOW_MINUTES` | `5` | complete minutes evaluated |
| `MAX_ERROR_RATIO` | `0.05` | combined 5xx limit (`0.05` or `5%`) |
| `MAX_WAIT_SECONDS` | `90` | cap for `wait_seconds` |
| `POLL_INTERVAL_SECONDS` | `0.5` | re-check interval while waiting |
| `REPORT_RETENTION_HOURS` | `24` | prune/reject reports older than this |
| `SQLITE_BUSY_TIMEOUT_MS` | `5000` | SQLite lock timeout |
| `PRUNE_ENABLED` | `true` | run the background retention sweeper thread |
| `PRUNE_BATCH_SIZE` | `500` | max expired rows deleted per committed batch |
| `PRUNE_INTERVAL_SECONDS` | `5` | idle time between sweeper passes |

## API examples

Submit a report for each gateway for each of the last five minutes. `minute`
must be an exact UTC minute boundary in the past:

```bash
curl -X POST http://localhost:8000/api/v1/reports \
  -H 'Content-Type: application/json' \
  -d '{"gateway_id":"gateway-a","minute":"2026-12-06T15:19:00Z","revision":1,"requests":1000,"errors5xx":10}'

curl -X POST http://localhost:8000/api/v1/reports \
  -H 'Content-Type: application/json' \
  -d '{"gateway_id":"gateway-b","minute":"2026-12-06T15:19:00Z","revision":1,"requests":1000,"errors5xx":10}'
```

Apply for clearance, optionally waiting for late reports:

```bash
curl -X POST http://localhost:8000/api/v1/clearances \
  -H 'Content-Type: application/json' \
  -d '{"release_id":"rel-2026-12-06.1","wait_seconds":30}'
```

Granted (`201`, or `200` on replay):

```json
{
  "granted": true,
  "outcome": "granted",
  "release_id": "rel-2026-12-06.1",
  "credential": "rc1_...",
  "window": {"start": "2026-12-06T15:19:00Z", "end": "2026-12-06T15:23:00Z", "minutes": 5},
  "total_requests": 10000,
  "total_errors": 100,
  "error_ratio": "0.01",
  "max_error_ratio": "0.05",
  "gateways": [
    {"gateway_id": "gateway-a", "revisions": {"2026-12-06T15:19:00Z": 1, "...": 1}},
    {"gateway_id": "gateway-b", "revisions": {"2026-12-06T15:19:00Z": 1, "...": 1}}
  ],
  "missing_reports": [],
  "reason": "ok",
  "detail": "all reports complete, requests observed and 5xx ratio within limit",
  "replayed": false
}
```

Refused (`409`) with `outcome` `deferred` (zero wait), `timeout` (wait
exhausted) or `denied` (no traffic / ratio exceeded), plus `reason` and
`missing_reports`.

A late report whose minute is already past retention is refused outright
(HTTP `422`, error `report_expired`) — expired minutes can never be filled
again, so they count as missing reports rather than being silently revived:

```json
{"detail": {"error": "report_expired",
            "detail": "report minute ... is older than the 24h retention period (cutoff ...)"}}
```

Look up a decision (works after restart):

```bash
curl http://localhost:8000/api/v1/clearances/rel-2026-12-06.1
```

Verify a credential:

```bash
curl -X POST http://localhost:8000/api/v1/credentials/verify \
  -H 'Content-Type: application/json' \
  -d '{"release_id":"rel-2026-12-06.1","credential":"rc1_..."}'
# {"release_id":"rel-2026-12-06.1","valid":true}
```

Full runnable walkthrough (reports, grant, replay, lookup, verify):

```bash
python examples/e2e_demo.py http://localhost:8000
```

### Backlog demo: cleanup does not block reports or signing

A short-retention compose profile makes the asynchronous sweeper observable.
It starts the service (six-minute retention, batches of five, one-second
interval), seeds an already-expired backlog into the same SQLite volume, and
then runs an API walkthrough that proves the backlog is still draining while
fresh reports are accepted, an expired late report is rejected, and a
credential is issued and verified:

```bash
./run_backlog_demo.sh
# or step by step:
docker compose -f docker-compose.yml -f docker-compose.backlog.yml up --build -d
docker compose -f docker-compose.yml -f docker-compose.backlog.yml \
    run --rm --entrypoint python clearance examples/seed_backlog.py --rows 40
python examples/backlog_demo.py http://localhost:8000
```

The demo polls `GET /api/v1/maintenance/pruner` and prints
`expired_remaining` shrinking to zero while the API keeps serving traffic.

## Local development

```bash
python3 -m pip install -r requirements-dev.txt
pytest -q
uvicorn app.main:app --reload
```

## Layout

```
app/config.py    environment settings and validation
app/domain.py    minute windows, revisions, evaluation rules, retention cutoff
app/db.py        SQLite schema, atomic writes, batched expired-row deletion
app/service.py   waiting, atomic first-grant, credential signing, expiry rules
app/pruner.py    background batched retention sweeper (off the write path)
app/api.py       HTTP schemas and endpoints
app/main.py      app factory, /healthz and sweeper lifespan
tests/           domain, service and API tests (incl. concurrency/restart)
examples/        runnable end-to-end and backlog demos
```
