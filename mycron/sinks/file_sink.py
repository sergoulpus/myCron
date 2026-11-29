"""Local rotating daily file logger for scheduler events and per-job outputs."""

from __future__ import annotations

import os
import time
from datetime import datetime
from pathlib import Path
from typing import Any, Optional

from .base import BaseSink, JobEvent


class LocalFileSink(BaseSink):
    """Writes daily scheduler logs and per-job output logs under logs/."""

    def __init__(self, logs_dir: Path, tz: Optional[Any] = None) -> None:
        super().__init__("local_file")
        self.logs_dir = logs_dir
        self.jobs_dir = logs_dir / "jobs"
        self.tz = tz

    def _now(self) -> datetime:
        return datetime.now(self.tz) if self.tz is not None else datetime.now()

    def _from_ts(self, ts: float) -> datetime:
        return (
            datetime.fromtimestamp(ts, tz=self.tz)
            if self.tz is not None
            else datetime.fromtimestamp(ts)
        )

    def write_scheduler_line(self, level: str, message: str) -> None:
        self.logs_dir.mkdir(parents=True, exist_ok=True)
        now = self._now()
        day = now.strftime("%Y-%m-%d")
        stamp = now.strftime("%Y-%m-%d %H:%M:%S")
        log_file = self.logs_dir / f"scheduler-{day}.log"
        with open(log_file, "a", encoding="utf-8", newline="\n") as fh:
            fh.write(f"[{stamp}] [{level}] {message}\n")

    def send(self, event: JobEvent) -> None:
        summary = (
            f"job={event.job_id} event={event.event_type} type={event.job_type} "
            f"trigger={event.trigger} duration_ms={event.duration_ms} "
            f"attempts={event.attempts}/{event.max_attempts} code={event.exit_code}"
        )
        if event.error_message:
            summary += f" err={event.error_message!r}"
        level = "ERROR" if event.event_type in ("error", "timeout") else (
            "WARN" if event.event_type == "skipped" else "INFO"
        )
        self.write_scheduler_line(level, summary)

        if event.event_type in ("start", "test"):
            return

        finished_dt = self._from_ts(event.finished_at or time.time())
        day = finished_dt.strftime("%Y-%m-%d")
        job_log_dir = self.jobs_dir / event.job_id
        job_log_dir.mkdir(parents=True, exist_ok=True)
        job_log_file = job_log_dir / f"{day}.log"
        stamp = finished_dt.strftime("%Y-%m-%d %H:%M:%S")

        header = (
            f"=== [{stamp}] status={event.event_type} trigger={event.trigger} "
            f"duration={event.duration_ms}ms attempts={event.attempts}/{event.max_attempts} "
            f"code={event.exit_code} ==="
        )
        with open(job_log_file, "a", encoding="utf-8", newline="\n") as fh:
            fh.write(header + "\n")
            if event.error_message:
                fh.write(f"[error] {event.error_message}\n")
            if event.output:
                fh.write(event.output.rstrip("\r\n") + "\n")
            fh.write("\n")


def cleanup_old_logs(logs_dir: Path, retention_days: int) -> int:
    """Remove .log files older than retention_days and prune empty subdirectories."""
    if retention_days <= 0 or not logs_dir.is_dir():
        return 0

    cutoff = time.time() - (retention_days * 86400)
    removed = 0
    for root, dirs, files in os.walk(logs_dir, topdown=False):
        for fname in files:
            if not fname.endswith(".log"):
                continue
            fpath = Path(root) / fname
            try:
                if fpath.stat().st_mtime < cutoff:
                    fpath.unlink()
                    removed += 1
            except OSError:
                pass
        for dname in dirs:
            dpath = Path(root) / dname
            try:
                if not any(dpath.iterdir()):
                    dpath.rmdir()
            except OSError:
                pass
    return removed
