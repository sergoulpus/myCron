"""Cross-platform non-blocking file mutex for preventing overlapping job runs."""

from __future__ import annotations

import json
import os
import time
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, Optional, Tuple

if os.name == "posix":
    import fcntl
else:
    import msvcrt


class JobLock:
    """Non-blocking per-job lock using fcntl.flock (POSIX) or msvcrt.locking (Windows)."""

    def __init__(
        self, lock_dir: Path, job_id: str, tz: Optional[Any] = None
    ) -> None:
        self.lock_dir = lock_dir
        self.job_id = job_id
        self.tz = tz
        self.lock_path = lock_dir / f"{job_id}.lock"
        self.meta_path = lock_dir / f"{job_id}.meta"
        self._fd: Optional[Any] = None
        self._acquired = False

    def try_acquire(self) -> bool:
        self.lock_dir.mkdir(parents=True, exist_ok=True)
        if os.name == "posix":
            fd = open(self.lock_path, "a+", encoding="utf-8")
            try:
                fcntl.flock(fd.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            except OSError:
                fd.close()
                return False
        else:
            if not self.lock_path.exists() or self.lock_path.stat().st_size == 0:
                self.lock_path.write_bytes(b"\0")
            fd = open(self.lock_path, "r+b")
            try:
                fd.seek(0)
                msvcrt.locking(fd.fileno(), msvcrt.LK_NBLCK, 1)
            except OSError:
                fd.close()
                return False

        self._fd = fd
        self._acquired = True
        self._write_meta()
        return True

    def _write_meta(self) -> None:
        started_str = (
            datetime.now(self.tz).strftime("%Y-%m-%dT%H:%M:%S%z")
            if self.tz is not None
            else time.strftime("%Y-%m-%dT%H:%M:%S%z")
        )
        payload = {
            "pid": os.getpid(),
            "started_at": started_str,
        }
        try:
            self.meta_path.write_text(json.dumps(payload), encoding="utf-8")
        except OSError:
            pass

    def release(self) -> None:
        if not self._acquired or self._fd is None:
            return
        try:
            if os.name == "posix":
                fcntl.flock(self._fd.fileno(), fcntl.LOCK_UN)
            else:
                self._fd.seek(0)
                msvcrt.locking(self._fd.fileno(), msvcrt.LK_UNLCK, 1)
        except OSError:
            pass
        try:
            self._fd.close()
        except OSError:
            pass
        try:
            if self.meta_path.exists():
                self.meta_path.unlink()
        except OSError:
            pass
        self._fd = None
        self._acquired = False

    def __enter__(self) -> "JobLock":
        if not self.try_acquire():
            raise RuntimeError(f"Job '{self.job_id}' is already locked")
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.release()


def probe_locked(lock_dir: Path, job_id: str) -> Tuple[bool, Optional[Dict[str, Any]]]:
    """Return (is_locked, metadata_dict) without leaving the lock held."""
    lock = JobLock(lock_dir, job_id)
    if lock.try_acquire():
        lock.release()
        return False, None

    meta: Optional[Dict[str, Any]] = None
    if lock.meta_path.is_file():
        try:
            meta = json.loads(lock.meta_path.read_text(encoding="utf-8"))
        except Exception:
            meta = None
    return True, meta
