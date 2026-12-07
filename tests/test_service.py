"""Service-level tests: revision booking, waiting, atomic grant, restart."""

import sqlite3
from decimal import Decimal

import pytest

from app.db import Database
from app.domain import iso_minute, last_complete_minutes, retention_cutoff
from app.pruner import ReportPruner
from app.service import ClearanceService, ReportExpired


def _seed(service, clock, *, requests=100, errors=0, revision=1, skip=()):
    minutes = last_complete_minutes(clock.now(), service.settings.window_minutes)
    for gateway in service.settings.gateway_ids:
        for minute in minutes:
            if (gateway, minute) in skip:
                continue
            service.ingest(
                gateway_id=gateway,
                minute=datetime_from_epoch(minute),
                revision=revision,
                requests=requests,
                errors=errors,
            )
    return minutes


def datetime_from_epoch(epoch: int):
    from datetime import datetime, timezone

    return datetime.fromtimestamp(epoch, tz=timezone.utc)


def test_retry_with_equal_or_lower_revision_is_ignored(service, clock):
    minute = datetime_from_epoch(last_complete_minutes(clock.now(), 5)[-1])
    accepted, rev = service.ingest(
        gateway_id="gateway-a", minute=minute, revision=5, requests=10, errors=1
    )
    assert (accepted, rev) == (True, 5)
    accepted, rev = service.ingest(
        gateway_id="gateway-a", minute=minute, revision=5, requests=999, errors=999
    )
    assert (accepted, rev) == (False, 5)
    accepted, rev = service.ingest(
        gateway_id="gateway-a", minute=minute, revision=4, requests=999, errors=999
    )
    assert (accepted, rev) == (False, 5)
    # A newer revision replaces the stored payload.
    accepted, rev = service.ingest(
        gateway_id="gateway-a", minute=minute, revision=6, requests=20, errors=2
    )
    assert (accepted, rev) == (True, 6)
    rows = service.db.fetch_reports([int(minute.timestamp())], ["gateway-a"])
    assert rows[0].request_count == 20 and rows[0].revision == 6


def test_unknown_gateway_and_bad_reports_rejected(service, clock):
    minute = datetime_from_epoch(last_complete_minutes(clock.now(), 5)[-1])
    with pytest.raises(Exception):
        service.ingest(
            gateway_id="gateway-c", minute=minute, revision=1, requests=1, errors=0
        )
    with pytest.raises(Exception):
        service.ingest(
            gateway_id="gateway-a", minute=minute, revision=1, requests=1, errors=2
        )
    # Non-boundary and future minutes are rejected.
    with pytest.raises(Exception):
        service.ingest(
            gateway_id="gateway-a",
            minute=minute.replace(second=30),
            revision=1,
            requests=1,
            errors=0,
        )


def test_clearance_granted_and_credential_signature(service, clock):
    _seed(service, clock, errors=3)
    outcome = service.request_clearance(release_id="rel-1")
    assert outcome.granted and outcome.http_status == 201
    assert outcome.clearance["credential"].startswith("rc1_")
    assert service.verify_credential("rel-1", outcome.clearance["credential"])
    assert not service.verify_credential("rel-1", "rc1_deadbeef")
    assert not service.verify_credential("rel-2", outcome.clearance["credential"])


def test_grant_records_highest_revision_per_gateway_minute(service, clock):
    minutes = _seed(service, clock, errors=0)
    # Late correction arrives with a higher revision before applying.
    service.ingest(
        gateway_id="gateway-a",
        minute=datetime_from_epoch(minutes[2]),
        revision=9,
        requests=10,
        errors=0,
    )
    outcome = service.request_clearance(release_id="rel-rev")
    revisions = outcome.clearance["revisions"]
    assert revisions["gateway-a"][iso_minute(minutes[2])] == 9
    assert revisions["gateway-b"][iso_minute(minutes[2])] == 1


def test_first_clearance_wins_on_reapply(service, clock):
    _seed(service, clock)
    first = service.request_clearance(release_id="rel-dup")
    second = service.request_clearance(release_id="rel-dup")
    assert first.outcome == "granted" and second.outcome == "existing"
    assert second.http_status == 200
    assert second.clearance["credential"] == first.clearance["credential"]


def test_zero_wait_defers_missing_reports(service, clock):
    _seed(service, clock, skip={("gateway-b", last_complete_minutes(clock.now(), 5)[-1])})
    outcome = service.request_clearance(release_id="rel-missing", wait_seconds=0)
    assert not outcome.granted
    assert outcome.outcome == "deferred"
    assert outcome.http_status == 409
    assert outcome.evaluation.reason == "missing_reports"


def test_wait_allows_late_report_to_complete_window(service, clock):
    minutes = last_complete_minutes(clock.now(), 5)
    missing_slot = ("gateway-b", minutes[-1])
    _seed(service, clock, skip={missing_slot})

    def late_report(_seconds):
        service.ingest(
            gateway_id="gateway-b",
            minute=datetime_from_epoch(missing_slot[1]),
            revision=1,
            requests=100,
            errors=0,
        )

    service.sleep = late_report
    outcome = service.request_clearance(release_id="rel-late", wait_seconds=10)
    assert outcome.granted
    # The window did not slide: it is still the same five minutes.
    assert outcome.clearance["window_start"] == minutes[0]
    assert outcome.clearance["window_end"] == minutes[-1]


def test_wait_is_capped_and_timed_out(service, clock):
    _seed(service, clock, skip={("gateway-b", last_complete_minutes(clock.now(), 5)[-1])})
    outcome = service.request_clearance(release_id="rel-timeout", wait_seconds=1000)
    assert not outcome.granted
    assert outcome.outcome == "timeout"
    # Wait budget was capped at the configured maximum.
    assert clock.monotonic() <= service.settings.max_wait_seconds + 1e-6


def test_window_is_fixed_at_arrival_even_if_time_moves(service, clock):
    minutes = _seed(service, clock, errors=0)
    clock.advance(120)  # two more minutes elapse; a re-request would slide it
    outcome = service.request_clearance(release_id="rel-fixed")
    # The seeded window is now in the past relative to the new clock, so the
    # latest window lacks data -> denied for missing reports, not granted.
    assert not outcome.granted
    assert outcome.evaluation.reason == "missing_reports"


def test_lookup_and_persistence_across_restart(settings, database, clock):
    service = ClearanceService(
        settings, database, clock=clock.now, monotonic=clock.monotonic, sleep=clock.advance
    )
    _seed(service, clock, errors=1)
    granted = service.request_clearance(release_id="rel-restart")
    assert granted.granted

    # Simulate a process restart: brand-new Database + service on the same file,
    # same clock so the stored window is still "current".
    fresh_db = Database(settings.database_path, settings.sqlite_busy_timeout_ms)
    fresh_db.initialize()
    restarted = ClearanceService(
        settings, fresh_db, clock=clock.now, monotonic=clock.monotonic, sleep=clock.advance
    )
    lookup = restarted.lookup("rel-restart")
    assert lookup is not None
    assert lookup.clearance["credential"] == granted.clearance["credential"]
    # Signing key persisted: the old credential still verifies after restart.
    assert restarted.verify_credential("rel-restart", granted.clearance["credential"])
    replay = restarted.request_clearance(release_id="rel-restart")
    assert replay.outcome == "existing"
    assert replay.clearance["credential"] == granted.clearance["credential"]


def test_ingest_does_not_prune_any_rows(service, clock):
    """The report write path no longer performs retention cleanup."""

    old_minute = last_complete_minutes(clock.now(), 5)[0] - 60 * 60 * 30
    # Expired rows cannot be ingested anymore; seed one straight into the db.
    service.db.record_report(
        gateway_id="gateway-a",
        minute_start=old_minute,
        revision=1,
        request_count=5,
        error_count=0,
        received_at=clock.now(),
    )
    fresh_minute = datetime_from_epoch(last_complete_minutes(clock.now(), 5)[-1])
    service.ingest(
        gateway_id="gateway-a", minute=fresh_minute, revision=1, requests=5, errors=0
    )
    # The ancient row is still physically present: cleanup belongs to the pruner.
    assert service.db.fetch_reports(
        [old_minute], ["gateway-a"], min_minute_start=0
    ) != []


def test_expired_late_report_is_explicitly_rejected(service, clock):
    cutoff = service.retention_cutoff_now()
    expired = datetime_from_epoch(cutoff - 60)
    boundary = datetime_from_epoch(cutoff)
    with pytest.raises(ReportExpired) as excinfo:
        service.ingest(
            gateway_id="gateway-a", minute=expired, revision=1, requests=5, errors=0
        )
    assert "retention" in str(excinfo.value)
    # The minute exactly on the cutoff is still within retention and accepted.
    accepted, _ = service.ingest(
        gateway_id="gateway-a", minute=boundary, revision=1, requests=5, errors=0
    )
    assert accepted is True


def test_expired_rows_count_as_missing_even_before_physical_delete(service, clock):
    """Retention is a read rule: not-yet-deleted rows are invisible to CI."""

    minutes = _seed(service, clock, errors=0)
    # Simulate time passing past retention without any physical cleanup.
    clock.advance(int(service.settings.report_retention_hours * 3600) + 120)
    # All seeded rows are still in the table ...
    assert service.db.fetch_reports(
        minutes, list(service.settings.gateway_ids), min_minute_start=0
    )
    # ... but a fresh application fixes its window on the new (empty) minutes,
    # and the old rows are treated as absent rather than reviving the window.
    current_minutes = last_complete_minutes(clock.now(), service.settings.window_minutes)
    evaluation = service.evaluate_minutes(current_minutes)
    assert evaluation.reason == "missing_reports"
    assert len(evaluation.missing_reports) == len(minutes) * len(
        service.settings.gateway_ids
    )


def test_waiting_window_marks_aged_out_minutes_as_missing(tmp_path, clock):
    """A minute that ages out during/around the wait is missing, window fixed."""

    settings = Settings(
        database_path=str(tmp_path / "short.db"),
        window_minutes=2,
        max_error_ratio=Decimal("0.05"),
        max_wait_seconds=60.0,
        poll_interval_seconds=0.25,
        report_retention_hours=3 / 60.0,  # three minutes, covers the 2-min window
        prune_enabled=False,
    )
    db = Database(settings.database_path, settings.sqlite_busy_timeout_ms)
    db.initialize()
    svc = ClearanceService(
        settings, db, clock=clock.now, monotonic=clock.monotonic, sleep=clock.advance
    )
    seeded = _seed(svc, clock, errors=0)

    # Four minutes later the request window overlaps the newest seeded minute,
    # but the three-minute retention cutoff already excludes it. Rows are NOT
    # physically deleted, so the slot can only surface as a missing report.
    clock.advance(4 * 60)
    cutoff = retention_cutoff(clock.now(), settings.report_retention_hours)
    assert seeded[-1] < cutoff
    assert db.fetch_reports(seeded, list(settings.gateway_ids), min_minute_start=0)
    # Window fixed at application time; it must not move while waiting.
    fixed_window = last_complete_minutes(clock.now(), settings.window_minutes)

    def advancing_sleep(seconds):
        # No late report ever arrives; time keeps passing during the poll.
        clock.advance(seconds)

    svc.sleep = advancing_sleep
    outcome = svc.request_clearance(release_id="rel-aged", wait_seconds=10)
    assert outcome.granted is False
    assert outcome.outcome == "timeout"
    assert outcome.evaluation.reason == "missing_reports"
    # The window never slid, even though time moved during the wait.
    assert list(outcome.evaluation.minutes) == fixed_window


def test_pruner_drains_backlog_in_batches_of_configured_size(service, clock):
    settings = service.settings
    db = service.db
    now = clock.now()
    cutoff = retention_cutoff(now, settings.report_retention_hours)
    # 13 expired rows spread over old minutes.
    for i in range(13):
        db.record_report(
            gateway_id="gateway-a" if i % 2 == 0 else "gateway-b",
            minute_start=cutoff - 60 * (i + 1),
            revision=1,
            request_count=1,
            error_count=0,
            received_at=now,
        )
    pruner = ReportPruner(
        settings, db, clock=clock.now, sleep=lambda _s: None
    )
    # Override the batch cap without mutating the frozen settings.
    object.__setattr__(settings, "prune_batch_size", 5)
    deleted = pruner.run_once()
    assert deleted == 13
    assert pruner.status().expired_remaining == 0
    assert pruner.status().batches_run == 3  # 5 + 5 + 3
    assert db.count_expired_reports(cutoff) == 0


def test_pruner_continues_after_batch_failure(service, clock, monkeypatch):
    settings = service.settings
    db = service.db
    now = clock.now()
    cutoff = retention_cutoff(now, settings.report_retention_hours)
    for i in range(6):
        db.record_report(
            gateway_id="gateway-a",
            minute_start=cutoff - 60 * (i + 1),
            revision=1,
            request_count=1,
            error_count=0,
            received_at=now,
        )
    object.__setattr__(settings, "prune_batch_size", 2)
    pruner = ReportPruner(settings, db, clock=clock.now, sleep=lambda _s: None)

    calls = {"n": 0}
    real_delete = db.delete_expired_reports_batch

    def flaky(cutoff_value, limit):
        calls["n"] += 1
        if calls["n"] == 1:
            raise sqlite3.OperationalError("simulated locked database")
        return real_delete(cutoff_value, limit)

    monkeypatch.setattr(db, "delete_expired_reports_batch", flaky)
    deleted = pruner.run_once()
    assert deleted == 6
    status = pruner.status()
    assert status.failed_batches == 1
    assert status.last_error is None  # cleared by the later success
    assert status.expired_remaining == 0


def test_pruner_resumes_after_restart(settings, database, clock):
    now = clock.now()
    cutoff = retention_cutoff(now, settings.report_retention_hours)
    for i in range(7):
        database.record_report(
            gateway_id="gateway-a",
            minute_start=cutoff - 60 * (i + 1),
            revision=1,
            request_count=1,
            error_count=0,
            received_at=now,
        )
    object.__setattr__(settings, "prune_batch_size", 3)
    first = ReportPruner(settings, database, clock=clock.now, sleep=lambda _s: None)
    assert first.run_once() == 7
    # A second, "restarted" pruner on the same file finds nothing left to do.
    restarted_db = Database(settings.database_path, settings.sqlite_busy_timeout_ms)
    restarted = ReportPruner(
        settings, restarted_db, clock=clock.now, sleep=lambda _s: None
    )
    assert restarted.run_once() == 0
    assert restarted.status().expired_remaining == 0


def test_pruner_runs_without_any_new_reports(settings, database, clock):
    """The sweeper keeps working on an idle service."""

    now = clock.now()
    cutoff = retention_cutoff(now, settings.report_retention_hours)
    for i in range(4):
        database.record_report(
            gateway_id="gateway-a",
            minute_start=cutoff - 60 * (i + 1),
            revision=1,
            request_count=1,
            error_count=0,
            received_at=now,
        )
    object.__setattr__(settings, "prune_batch_size", 2)
    object.__setattr__(settings, "prune_interval_seconds", 0.01)
    pruner = ReportPruner(
        settings, database, clock=clock.now, sleep=lambda _s: clock.advance(0)
    )
    pruner.start()
    try:
        deadline = clock.monotonic() + 5
        while pruner.status().expired_remaining and clock.monotonic() < deadline:
            pruner._stop.wait(0.01)
        assert pruner.status().expired_remaining == 0
    finally:
        pruner.stop()
