"""Background retention sweeper for expired gateway reports.

Cleanup deliberately runs *outside* the ``POST /api/v1/reports`` write path:
gateway ingestion and CI clearance writes only take the short write lock they
need, while a dedicated daemon thread drains the expired backlog in bounded
batches on a fixed interval.

Properties
----------
* Keeps running when no reports arrive -- retention is time based, so an idle
  service still has to drain rows that aged out.
* Each batch is its own committed transaction with a configurable row cap.
* A failing batch is rolled back by the database layer, logged, and retried on
  the next tick; the sweeper never loses its place because "what is left" is
  answered by the rows themselves, not by in-memory state.
* Restart-safe: there is no progress table to corrupt. After a restart the new
  sweeper recomputes the cutoff and deletes whatever expired rows remain.
"""

from __future__ import annotations

import logging
import threading
import time
from dataclasses import dataclass
from datetime import datetime
from typing import Callable

from .config import Settings
from .db import Database
from .domain import retention_cutoff, utc_now

logger = logging.getLogger("clearance.pruner")

# Consecutive batch failures tolerated within one sweep before the thread backs
# off for a full interval. Failures do not stop the loop; the backlog is simply
# retried on the next tick.
_MAX_CONSECUTIVE_FAILURES = 3


@dataclass(frozen=True)
class PrunerStatus:
    enabled: bool
    running: bool
    retention_hours: float
    batch_size: int
    interval_seconds: float
    cutoff_minute: int | None
    expired_remaining: int
    batches_run: int
    rows_deleted: int
    failed_batches: int
    last_error: str | None
    last_deleted_at: str | None


class ReportPruner:
    def __init__(
        self,
        settings: Settings,
        database: Database,
        *,
        clock: Callable[[], datetime] = utc_now,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self.settings = settings
        self.db = database
        self.clock = clock
        self.sleep = sleep
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._lock = threading.Lock()
        self._batches_run = 0
        self._rows_deleted = 0
        self._failed_batches = 0
        self._last_error: str | None = None
        self._last_deleted_at: str | None = None

    # -- introspection ----------------------------------------------------
    def status(self) -> PrunerStatus:
        cutoff = retention_cutoff(self.clock(), self.settings.report_retention_hours)
        with self._lock:
            remaining = self.db.count_expired_reports(cutoff)
            return PrunerStatus(
                enabled=self.settings.prune_enabled,
                running=self._thread is not None and self._thread.is_alive(),
                retention_hours=self.settings.report_retention_hours,
                batch_size=self.settings.prune_batch_size,
                interval_seconds=self.settings.prune_interval_seconds,
                cutoff_minute=cutoff,
                expired_remaining=remaining,
                batches_run=self._batches_run,
                rows_deleted=self._rows_deleted,
                failed_batches=self._failed_batches,
                last_error=self._last_error,
                last_deleted_at=self._last_deleted_at,
            )

    # -- one sweep --------------------------------------------------------
    def run_once(self) -> int:
        """Drain currently-expired rows in batches; return rows deleted.

        The cutoff is computed once for the whole sweep. Each batch commits
        independently, so rows already deleted stay deleted if a later batch
        (or the process) fails.
        """

        cutoff = retention_cutoff(self.clock(), self.settings.report_retention_hours)
        failures = 0
        deleted_total = 0
        while not self._stop.is_set():
            try:
                deleted = self.db.delete_expired_reports_batch(
                    cutoff, self.settings.prune_batch_size
                )
            except Exception as exc:  # pragma: no cover - exercised via tests
                failures += 1
                with self._lock:
                    self._failed_batches += 1
                    self._last_error = f"{type(exc).__name__}: {exc}"
                logger.warning(
                    "prune batch failed (attempt %d); will retry: %s", failures, exc
                )
                if failures >= _MAX_CONSECUTIVE_FAILURES:
                    logger.error(
                        "prune sweep aborting after %d consecutive failures; "
                        "%d expired rows remain and will be retried next interval",
                        failures,
                        self.db.count_expired_reports(cutoff),
                    )
                    break
                continue

            failures = 0
            if deleted == 0:
                break
            with self._lock:
                self._batches_run += 1
                self._rows_deleted += deleted
                self._last_error = None
                self._last_deleted_at = (
                    self.clock().astimezone().isoformat(timespec="seconds")
                )
            deleted_total += deleted
            logger.info("prune batch deleted %d expired report rows", deleted)
            if deleted < self.settings.prune_batch_size:
                break
        return deleted_total

    # -- thread lifecycle -------------------------------------------------
    def _loop(self) -> None:
        logger.info(
            "report pruner started: retention=%sh, batch_size=%d, interval=%ss",
            self.settings.report_retention_hours,
            self.settings.prune_batch_size,
            self.settings.prune_interval_seconds,
        )
        while not self._stop.is_set():
            try:
                self.run_once()
            except Exception as exc:  # defensive: the thread must never die
                with self._lock:
                    self._last_error = f"{type(exc).__name__}: {exc}"
                logger.exception("pruner sweep raised and will be retried: %s", exc)
            # Interruptible sleep so shutdown does not wait a full interval.
            if self._stop.wait(self.settings.prune_interval_seconds):
                break
        logger.info("report pruner stopped")

    def start(self) -> None:
        if not self.settings.prune_enabled:
            logger.info("report pruner disabled by configuration")
            return
        if self._thread is not None and self._thread.is_alive():
            return
        self._stop.clear()
        self._thread = threading.Thread(
            target=self._loop,
            name="report-pruner",
            daemon=True,
        )
        self._thread.start()

    def stop(self, timeout: float = 10.0) -> None:
        self._stop.set()
        thread = self._thread
        if thread is not None and thread.is_alive() and thread is not threading.current_thread():
            thread.join(timeout=timeout)
        self._thread = None
