"""SQLite WAL state and run history persistence."""

from __future__ import annotations

import contextlib
import json
import sqlite3
import time
from pathlib import Path
from typing import Any, Dict, Iterator, List, Optional, Tuple


class StateStore:
    """Thread/process-safe SQLite store for job schedules, streaks, and run history."""

    def __init__(self, db_path: Path) -> None:
        self.db_path = db_path
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_schema()

    @contextlib.contextmanager
    def _connect(self) -> Iterator[sqlite3.Connection]:
        conn = sqlite3.connect(str(self.db_path), timeout=15.0)
        conn.row_factory = sqlite3.Row
        try:
            conn.execute("PRAGMA journal_mode=WAL;")
            conn.execute("PRAGMA synchronous=NORMAL;")
            conn.execute("PRAGMA busy_timeout=5000;")
            with conn:
                yield conn
        finally:
            conn.close()

    def _init_schema(self) -> None:
        with self._connect() as conn:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS job_state (
                    job_id TEXT PRIMARY KEY,
                    last_scheduled_at INTEGER,
                    last_started_at REAL,
                    last_finished_at REAL,
                    last_status TEXT,
                    last_duration_ms INTEGER,
                    last_exit_code INTEGER,
                    last_error TEXT,
                    consecutive_failures INTEGER NOT NULL DEFAULT 0,
                    target_alert_ts TEXT NOT NULL DEFAULT '{}'
                );

                CREATE TABLE IF NOT EXISTS job_runs (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    job_id TEXT NOT NULL,
                    trigger TEXT NOT NULL,
                    started_at REAL NOT NULL,
                    finished_at REAL NOT NULL,
                    duration_ms INTEGER NOT NULL,
                    status TEXT NOT NULL,
                    attempts INTEGER NOT NULL DEFAULT 1,
                    exit_code INTEGER,
                    error_message TEXT,
                    output_tail TEXT
                );

                CREATE INDEX IF NOT EXISTS idx_job_runs_job_started
                    ON job_runs (job_id, started_at DESC);

                CREATE INDEX IF NOT EXISTS idx_job_runs_started
                    ON job_runs (started_at DESC);

                CREATE TABLE IF NOT EXISTS kv_meta (
                    key TEXT PRIMARY KEY,
                    value TEXT
                );
                """
            )

    def get_job_state(self, job_id: str) -> Optional[Dict[str, Any]]:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT * FROM job_state WHERE job_id = ?", (job_id,)
            ).fetchone()
            return dict(row) if row else None

    def get_all_states(self) -> Dict[str, Dict[str, Any]]:
        with self._connect() as conn:
            rows = conn.execute("SELECT * FROM job_state").fetchall()
            return {row["job_id"]: dict(row) for row in rows}

    def mark_dispatched(self, job_id: str, scheduled_epoch: int) -> None:
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO job_state (job_id, last_scheduled_at)
                VALUES (?, ?)
                ON CONFLICT(job_id) DO UPDATE SET
                    last_scheduled_at = excluded.last_scheduled_at
                """,
                (job_id, scheduled_epoch),
            )

    def record_start(self, job_id: str, started_at: Optional[float] = None) -> None:
        ts = started_at if started_at is not None else time.time()
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO job_state (job_id, last_started_at, last_status)
                VALUES (?, ?, 'running')
                ON CONFLICT(job_id) DO UPDATE SET
                    last_started_at = excluded.last_started_at,
                    last_status = 'running'
                """,
                (job_id, ts),
            )

    def record_skipped(self, job_id: str, scheduled_epoch: int, reason: str) -> None:
        now = time.time()
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO job_state (job_id, last_scheduled_at, last_status, last_error)
                VALUES (?, ?, 'skipped', ?)
                ON CONFLICT(job_id) DO UPDATE SET
                    last_scheduled_at = excluded.last_scheduled_at,
                    last_status = 'skipped',
                    last_error = excluded.last_error
                """,
                (job_id, scheduled_epoch, reason),
            )
            conn.execute(
                """
                INSERT INTO job_runs (
                    job_id, trigger, started_at, finished_at, duration_ms,
                    status, attempts, exit_code, error_message, output_tail
                ) VALUES (?, 'cron', ?, ?, 0, 'skipped', 0, NULL, ?, '')
                """,
                (job_id, now, now, reason),
            )

    def record_finish(
        self,
        job_id: str,
        *,
        trigger: str,
        started_at: float,
        finished_at: float,
        duration_ms: int,
        status: str,
        attempts: int,
        exit_code: Optional[int],
        error_message: str,
        output_tail: str,
    ) -> Tuple[int, int, bool]:
        """Record job completion.

        Returns (consecutive_failures_now, prior_failures, was_failing).
        """
        with self._connect() as conn:
            row = conn.execute(
                "SELECT consecutive_failures, target_alert_ts FROM job_state WHERE job_id = ?",
                (job_id,),
            ).fetchone()
            prev_failures = int(row["consecutive_failures"]) if row else 0
            target_alert_ts = row["target_alert_ts"] if row else "{}"

            if status == "ok":
                was_failing = prev_failures > 0
                prior_failures = prev_failures
                new_failures = 0
                target_alert_ts = "{}"
            else:
                was_failing = False
                prior_failures = prev_failures
                new_failures = prev_failures + 1

            conn.execute(
                """
                INSERT INTO job_state (
                    job_id, last_started_at, last_finished_at, last_status,
                    last_duration_ms, last_exit_code, last_error,
                    consecutive_failures, target_alert_ts
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(job_id) DO UPDATE SET
                    last_started_at = excluded.last_started_at,
                    last_finished_at = excluded.last_finished_at,
                    last_status = excluded.last_status,
                    last_duration_ms = excluded.last_duration_ms,
                    last_exit_code = excluded.last_exit_code,
                    last_error = excluded.last_error,
                    consecutive_failures = excluded.consecutive_failures,
                    target_alert_ts = excluded.target_alert_ts
                """,
                (
                    job_id,
                    started_at,
                    finished_at,
                    status,
                    duration_ms,
                    exit_code,
                    error_message,
                    new_failures,
                    target_alert_ts,
                ),
            )

            conn.execute(
                """
                INSERT INTO job_runs (
                    job_id, trigger, started_at, finished_at, duration_ms,
                    status, attempts, exit_code, error_message, output_tail
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    job_id,
                    trigger,
                    started_at,
                    finished_at,
                    duration_ms,
                    status,
                    attempts,
                    exit_code,
                    error_message,
                    output_tail[-2000:] if output_tail else "",
                ),
            )
            return new_failures, prior_failures, was_failing

    def should_throttle_target(
        self,
        job_id: str,
        target_name: str,
        throttle_min: int,
        now_ts: Optional[float] = None,
    ) -> bool:
        if throttle_min <= 0:
            return False
        now = now_ts if now_ts is not None else time.time()
        with self._connect() as conn:
            row = conn.execute(
                "SELECT target_alert_ts FROM job_state WHERE job_id = ?", (job_id,)
            ).fetchone()
            if not row:
                return False
            try:
                mapping = json.loads(row["target_alert_ts"] or "{}")
            except json.JSONDecodeError:
                return False
            last_sent = mapping.get(target_name)
            if last_sent is None:
                return False
            return (now - float(last_sent)) < (throttle_min * 60)

    def mark_target_alerted(
        self, job_id: str, target_name: str, now_ts: Optional[float] = None
    ) -> None:
        now = now_ts if now_ts is not None else time.time()
        with self._connect() as conn:
            row = conn.execute(
                "SELECT target_alert_ts FROM job_state WHERE job_id = ?", (job_id,)
            ).fetchone()
            mapping: Dict[str, float] = {}
            if row and row["target_alert_ts"]:
                try:
                    mapping = json.loads(row["target_alert_ts"])
                except json.JSONDecodeError:
                    mapping = {}
            mapping[target_name] = now
            conn.execute(
                """
                INSERT INTO job_state (job_id, target_alert_ts)
                VALUES (?, ?)
                ON CONFLICT(job_id) DO UPDATE SET
                    target_alert_ts = excluded.target_alert_ts
                """,
                (job_id, json.dumps(mapping)),
            )

    def get_recent_runs(
        self, job_id: Optional[str] = None, limit: int = 20
    ) -> List[Dict[str, Any]]:
        with self._connect() as conn:
            if job_id:
                rows = conn.execute(
                    "SELECT * FROM job_runs WHERE job_id = ? ORDER BY id DESC LIMIT ?",
                    (job_id, limit),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM job_runs ORDER BY id DESC LIMIT ?",
                    (limit,),
                ).fetchall()
            return [dict(r) for r in rows]

    def get_meta(self, key: str) -> Optional[str]:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT value FROM kv_meta WHERE key = ?", (key,)
            ).fetchone()
            return str(row["value"]) if row else None

    def set_meta(self, key: str, value: str) -> None:
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO kv_meta (key, value) VALUES (?, ?)
                ON CONFLICT(key) DO UPDATE SET value = excluded.value
                """,
                (key, value),
            )

    def prune(self, history_retention_days: int, max_runs_per_job: int) -> int:
        deleted = 0
        with self._connect() as conn:
            if history_retention_days > 0:
                cutoff = time.time() - (history_retention_days * 86400)
                cur = conn.execute(
                    "DELETE FROM job_runs WHERE started_at < ?", (cutoff,)
                )
                deleted += cur.rowcount

            if max_runs_per_job > 0:
                job_rows = conn.execute(
                    "SELECT DISTINCT job_id FROM job_runs"
                ).fetchall()
                for jr in job_rows:
                    jid = jr["job_id"]
                    cur = conn.execute(
                        """
                        DELETE FROM job_runs
                        WHERE job_id = ? AND id NOT IN (
                            SELECT id FROM job_runs
                            WHERE job_id = ?
                            ORDER BY id DESC
                            LIMIT ?
                        )
                        """,
                        (jid, jid, max_runs_per_job),
                    )
                    deleted += cur.rowcount
        return deleted
