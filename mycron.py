#!/usr/bin/env python3
"""myCron CLI and detached cron multiplexer entry point."""

from __future__ import annotations

import argparse
import os
import random
import socket
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path
from typing import List, Optional

from mycron import __version__
from mycron.config import AppConfig, ConfigError, JobConfig, load_config
from mycron.heartbeat import maybe_send_heartbeat
from mycron.locks import JobLock, probe_locked
from mycron.runner import execute_job, expand_path, resolve_python_interpreter
from mycron.sinks import SinkDispatcher, build_sink
from mycron.sinks.base import JobEvent
from mycron.sinks.file_sink import LocalFileSink, cleanup_old_logs
from mycron.store import StateStore


def _paths(config: AppConfig) -> tuple[Path, Path, Path, Path]:
    data_dir = config.base_dir / "data"
    logs_dir = config.base_dir / "logs"
    locks_dir = data_dir / "locks"
    alerts_dir = data_dir / "alerts"
    return data_dir / "mycron.db", logs_dir, locks_dir, alerts_dir


def apply_process_timezone(config: AppConfig) -> None:
    """Propagate configured settings.timezone to process TZ and child jobs."""
    if not config.settings.timezone:
        return
    tz_name = config.settings.timezone.strip()
    os.environ["TZ"] = tz_name
    config.env_map.setdefault("TZ", tz_name)
    if hasattr(time, "tzset"):
        try:
            time.tzset()
        except Exception:
            pass


def _spawn_detached_worker(config_path: Path, job_id: str) -> None:
    cmd = [
        sys.executable,
        str(Path(__file__).resolve()),
        "--config",
        str(config_path),
        "--internal-worker",
        job_id,
    ]
    popen_kwargs: dict = {
        "stdin": subprocess.DEVNULL,
        "stdout": subprocess.DEVNULL,
        "stderr": subprocess.DEVNULL,
        "close_fds": True,
    }
    if os.name == "posix":
        popen_kwargs["start_new_session"] = True
    else:
        flags = 0
        for attr in ("DETACHED_PROCESS", "CREATE_NEW_PROCESS_GROUP", "CREATE_NO_WINDOW"):
            flags |= getattr(subprocess, attr, 0)
        popen_kwargs["creationflags"] = flags
    subprocess.Popen(cmd, **popen_kwargs)


def _flush_alerts(alerts_dir: Path) -> List[str]:
    if not alerts_dir.is_dir():
        return []
    messages: List[str] = []
    for err_file in sorted(alerts_dir.glob("*.err")):
        try:
            messages.append(err_file.read_text(encoding="utf-8").strip())
            err_file.unlink()
        except OSError:
            pass
    return [m for m in messages if m]


def _write_alert(alerts_dir: Path, job_id: str, text: str) -> None:
    alerts_dir.mkdir(parents=True, exist_ok=True)
    fname = f"{int(time.time() * 1000)}_{job_id}.err"
    (alerts_dir / fname).write_text(text + "\n", encoding="utf-8", newline="\n")


def _run_job_body(
    config: AppConfig,
    job: JobConfig,
    store: StateStore,
    file_sink: LocalFileSink,
    dispatcher: SinkDispatcher,
    alerts_dir: Path,
    *,
    trigger: str,
    stream_to_console: bool,
    notify_external: bool,
    apply_jitter: bool,
) -> int:
    if apply_jitter and job.jitter_sec > 0:
        time.sleep(random.uniform(0, job.jitter_sec))

    hostname = socket.gethostname()
    max_attempts = 1 + max(0, job.retries)
    start_ts = time.time()
    store.record_start(job.id, start_ts)

    if dispatcher.any_target_wants("start", job):
        dispatcher.dispatch(
            JobEvent(
                event_type="start",
                job_id=job.id,
                job_type=job.job_type,
                schedule=job.schedule,
                trigger=trigger,
                started_at=start_ts,
                finished_at=start_ts,
                duration_ms=0,
                attempts=1,
                max_attempts=max_attempts,
                exit_code=None,
                error_message="",
                output="",
                hostname=hostname,
            ),
            job,
            include_external=notify_external,
        )

    outcome = execute_job(
        job,
        config.base_dir,
        config.env_map,
        stream_to_console=stream_to_console,
    )

    consec, prior, was_failing = store.record_finish(
        job.id,
        trigger=trigger,
        started_at=outcome.started_at,
        finished_at=outcome.finished_at,
        duration_ms=outcome.duration_ms,
        status=outcome.status,
        attempts=outcome.attempts,
        exit_code=outcome.exit_code,
        error_message=outcome.error_message,
        output_tail=outcome.output,
    )

    event = JobEvent(
        event_type=outcome.status,
        job_id=job.id,
        job_type=job.job_type,
        schedule=job.schedule,
        trigger=trigger,
        started_at=outcome.started_at,
        finished_at=outcome.finished_at,
        duration_ms=outcome.duration_ms,
        attempts=outcome.attempts,
        max_attempts=max_attempts,
        exit_code=outcome.exit_code,
        error_message=outcome.error_message,
        output=outcome.output,
        consecutive_failures=consec,
        prior_failures=prior,
        hostname=hostname,
    )
    dispatcher.dispatch(
        event,
        job,
        was_failing=was_failing,
        include_external=notify_external,
    )

    if config.settings.exit_nonzero_on_error and outcome.status in ("error", "timeout"):
        _write_alert(
            alerts_dir,
            job.id,
            f"[{job.id}] {outcome.status.upper()} (code={outcome.exit_code}): {outcome.error_message}",
        )

    return 0 if outcome.status == "ok" else 1


def cmd_tick(config: AppConfig) -> int:
    db_path, logs_dir, locks_dir, alerts_dir = _paths(config)
    tz = config.settings.get_tzinfo()
    store = StateStore(db_path)
    file_sink = LocalFileSink(logs_dir, tz=tz)
    dispatcher = SinkDispatcher(config, file_sink, store)
    hostname = socket.gethostname()

    pending_alerts = _flush_alerts(alerts_dir)
    for msg in pending_alerts:
        print(msg)

    now = datetime.now(tz) if tz is not None else datetime.now()
    now_min = now.replace(second=0, microsecond=0)
    now_min_ts = int(now_min.timestamp())

    for job in config.jobs.values():
        if not job.enabled:
            continue

        state = store.get_job_state(job.id)
        last_sched = state["last_scheduled_at"] if state else None

        # A new job matching this minute is due even if this is its last run.
        if last_sched is not None or not job.cron.matches(now_min):
            baseline = (
                now_min if last_sched is None
                else datetime.fromtimestamp(int(last_sched), tz=tz)
            )
            try:
                next_due = job.cron.next_run_after(baseline)
            except ValueError as exc:
                file_sink.write_scheduler_line("WARN", f"Skipping job '{job.id}': {exc}")
                continue

            if last_sched is None:
                store.mark_dispatched(job.id, now_min_ts)
                file_sink.write_scheduler_line(
                    "INFO",
                    f"Initialized baseline for new job '{job.id}'; next due at "
                    f"{next_due.isoformat()}",
                )
            if now_min < next_due:
                continue

        locked, meta = probe_locked(locks_dir, job.id)
        if locked:
            pid_note = f" (PID {meta['pid']})" if meta and "pid" in meta else ""
            reason = f"Overlap lock held by active run{pid_note}"
            store.record_skipped(job.id, now_min_ts, reason)
            dispatcher.dispatch(
                JobEvent(
                    event_type="skipped",
                    job_id=job.id,
                    job_type=job.job_type,
                    schedule=job.schedule,
                    trigger="cron",
                    started_at=time.time(),
                    finished_at=time.time(),
                    duration_ms=0,
                    attempts=0,
                    max_attempts=1 + max(0, job.retries),
                    exit_code=None,
                    error_message=reason,
                    output="",
                    hostname=hostname,
                ),
                job,
                include_external=True,
            )
            continue

        store.mark_dispatched(job.id, now_min_ts)
        _spawn_detached_worker(config.config_path, job.id)
        file_sink.write_scheduler_line(
            "DEBUG", f"Dispatched detached worker for job={job.id}"
        )

    # Once-daily log and SQLite history cleanup
    now_ts = time.time()
    last_maint_raw = store.get_meta("last_maintenance_at")
    run_maint = True
    if last_maint_raw is not None:
        try:
            run_maint = (now_ts - float(last_maint_raw)) >= 86400
        except ValueError:
            run_maint = True
    if run_maint:
        removed_logs = cleanup_old_logs(logs_dir, config.settings.log_retention_days)
        removed_rows = store.prune(
            config.settings.history_retention_days, config.settings.max_runs_per_job
        )
        store.set_meta("last_maintenance_at", str(now_ts))
        if removed_logs or removed_rows:
            file_sink.write_scheduler_line(
                "INFO",
                f"Daily maintenance removed {removed_logs} old log file(s) and {removed_rows} old run(s)",
            )

    maybe_send_heartbeat(
        config.heartbeat,
        store,
        lambda msg: file_sink.write_scheduler_line("WARN", msg),
    )

    if config.settings.exit_nonzero_on_error and pending_alerts:
        return 1
    return 0


def cmd_worker(config: AppConfig, job_id: str) -> int:
    job = config.jobs.get(job_id)
    if job is None:
        return 1
    db_path, logs_dir, locks_dir, alerts_dir = _paths(config)
    tz = config.settings.get_tzinfo()
    store = StateStore(db_path)
    file_sink = LocalFileSink(logs_dir, tz=tz)
    dispatcher = SinkDispatcher(config, file_sink, store)

    lock = JobLock(locks_dir, job.id, tz=tz)
    if not lock.try_acquire():
        file_sink.write_scheduler_line(
            "WARN", f"Worker skipped job={job.id}: lock acquired by another process"
        )
        return 0

    try:
        return _run_job_body(
            config,
            job,
            store,
            file_sink,
            dispatcher,
            alerts_dir,
            trigger="cron",
            stream_to_console=False,
            notify_external=True,
            apply_jitter=True,
        )
    finally:
        lock.release()


def cmd_run(
    config: AppConfig, job_id: str, *, notify: bool, respect_jitter: bool
) -> int:
    job = config.jobs.get(job_id)
    if job is None:
        print(f"Error: unknown job '{job_id}'", file=sys.stderr)
        return 2

    db_path, logs_dir, locks_dir, alerts_dir = _paths(config)
    tz = config.settings.get_tzinfo()
    store = StateStore(db_path)
    file_sink = LocalFileSink(logs_dir, tz=tz)
    dispatcher = SinkDispatcher(config, file_sink, store)

    lock = JobLock(locks_dir, job.id, tz=tz)
    if not lock.try_acquire():
        _, meta = probe_locked(locks_dir, job.id)
        pid_note = f" (PID {meta['pid']})" if meta and "pid" in meta else ""
        print(
            f"Error: job '{job.id}' is currently locked by another running instance{pid_note}",
            file=sys.stderr,
        )
        return 1

    print(f"[myCron] Running '{job.id}' ({job.job_type}) synchronously...")
    try:
        rc = _run_job_body(
            config,
            job,
            store,
            file_sink,
            dispatcher,
            alerts_dir,
            trigger="manual",
            stream_to_console=True,
            notify_external=notify,
            apply_jitter=respect_jitter,
        )
        state = store.get_job_state(job.id)
        if state:
            print(
                f"\n[myCron] Finished status={state['last_status']} "
                f"duration={state['last_duration_ms']}ms code={state['last_exit_code']}"
            )
        return rc
    finally:
        lock.release()


def cmd_list(config: AppConfig) -> int:
    db_path, _, locks_dir, _ = _paths(config)
    store = StateStore(db_path)
    states = store.get_all_states()
    tz = config.settings.get_tzinfo()
    now_min = (datetime.now(tz) if tz is not None else datetime.now()).replace(
        second=0, microsecond=0
    )

    if not config.jobs:
        print("No jobs configured in config.jsonc.")
        return 0

    headers = [
        "JOB ID",
        "ON",
        "TYPE",
        "SCHEDULE",
        "LAST RUN",
        "STATUS",
        "DUR",
        "NEXT RUN",
        "LOCK",
    ]
    rows: List[List[str]] = [headers]
    for job in config.jobs.values():
        st = states.get(job.id)
        last_run = "-"
        status = "-"
        dur = "-"
        if st:
            if st.get("last_finished_at"):
                last_run = datetime.fromtimestamp(
                    float(st["last_finished_at"]), tz=tz
                ).strftime("%m-%d %H:%M:%S")
            status = str(st.get("last_status") or "-")
            if st.get("last_duration_ms") is not None:
                dur = f"{st['last_duration_ms']}ms"

        next_dt = "-"
        if job.enabled:
            try:
                next_dt = job.cron.next_run_after(now_min).strftime("%m-%d %H:%M")
            except ValueError:
                next_dt = "No match"
        locked, meta = probe_locked(locks_dir, job.id)
        lock_str = (
            f"PID {meta['pid']}" if locked and meta and "pid" in meta else (
                "LOCKED" if locked else "-"
            )
        )
        rows.append(
            [
                job.id,
                "yes" if job.enabled else "no",
                job.job_type,
                job.schedule,
                last_run,
                status,
                dur,
                next_dt,
                lock_str,
            ]
        )

    widths = [max(len(r[i]) for r in rows) for i in range(len(headers))]
    for idx, r in enumerate(rows):
        print("  ".join(r[i].ljust(widths[i]) for i in range(len(headers))))
        if idx == 0:
            print("  ".join("-" * widths[i] for i in range(len(headers))))
    return 0


def cmd_history(config: AppConfig, job_id: Optional[str], limit: int) -> int:
    db_path, _, _, _ = _paths(config)
    store = StateStore(db_path)
    runs = store.get_recent_runs(job_id=job_id, limit=limit)
    if not runs:
        print("No run history recorded yet.")
        return 0

    tz = config.settings.get_tzinfo()
    headers = ["ID", "JOB ID", "STARTED", "TRIGGER", "STATUS", "ATT", "CODE", "DUR", "ERROR"]
    rows: List[List[str]] = [headers]
    for r in runs:
        started = datetime.fromtimestamp(float(r["started_at"]), tz=tz).strftime(
            "%Y-%m-%d %H:%M:%S"
        )
        err = (r.get("error_message") or "")[:45]
        rows.append(
            [
                str(r["id"]),
                str(r["job_id"]),
                started,
                str(r["trigger"]),
                str(r["status"]),
                str(r["attempts"]),
                str(r["exit_code"]) if r["exit_code"] is not None else "-",
                f"{r['duration_ms']}ms",
                err,
            ]
        )
    widths = [max(len(r[i]) for r in rows) for i in range(len(headers))]
    for idx, r in enumerate(rows):
        print("  ".join(r[i].ljust(widths[i]) for i in range(len(headers))))
        if idx == 0:
            print("  ".join("-" * widths[i] for i in range(len(headers))))
    return 0


def cmd_logs(config: AppConfig, job_id: str, lines: int) -> int:
    _, logs_dir, _, _ = _paths(config)
    job_dir = logs_dir / "jobs" / job_id
    if not job_dir.is_dir():
        print(f"No logs found for job '{job_id}' ({job_dir})")
        return 1
    log_files = sorted(job_dir.glob("*.log"))
    if not log_files:
        print(f"No log files found in {job_dir}")
        return 1
    latest = log_files[-1]
    content = latest.read_text(encoding="utf-8", errors="replace").splitlines()
    print(f"=== {latest} (last {min(lines, len(content))} lines) ===")
    for line in content[-lines:]:
        print(line)
    return 0


def cmd_test_target(config: AppConfig, target_name: Optional[str]) -> int:
    if target_name:
        target = config.targets.get(target_name)
        if target is None:
            print(f"Error: unknown target '{target_name}'", file=sys.stderr)
            return 2
        selected = [target]
    else:
        selected = [t for t in config.targets.values() if t.enabled]
        if not selected:
            print(
                "No external targets are enabled in config.jsonc (Discord/webhook logging is optional).\n"
                "To test a disabled target after setting its webhook_url in .env, pass its name:\n"
                "  python3 mycron.py test-target discord_alerts"
            )
            return 0

    now = time.time()
    event = JobEvent(
        event_type="test",
        job_id="myCron_test",
        job_type="system",
        schedule="* * * * *",
        trigger="test",
        started_at=now,
        finished_at=now,
        duration_ms=42,
        attempts=1,
        max_attempts=1,
        exit_code=0,
        error_message="",
        output="Hello from myCron v2! Webhook target test succeeded.",
        hostname=socket.gethostname(),
    )

    rc = 0
    for target in selected:
        if not target.webhook_url:
            print(
                f"[FAIL] {target.name} ({target.type}): webhook_url is empty (check .env)",
                file=sys.stderr,
            )
            rc = 1
            continue
        try:
            sink = build_sink(target)
            sink.send(event)
            print(f"[OK]   {target.name} ({target.type}): test notification sent")
        except Exception as exc:
            print(f"[FAIL] {target.name} ({target.type}): {exc}", file=sys.stderr)
            rc = 1
    return rc


def cmd_validate(config: AppConfig, warnings: List[str]) -> int:
    print(f"Config OK: {config.config_path}")
    if len(config.loaded_files) > 1:
        extra = ", ".join(str(p.relative_to(config.base_dir)) if p.is_relative_to(config.base_dir) else str(p) for p in config.loaded_files[1:])
        print(f"  Loaded:  {extra}")
    print(
        f"  Jobs: {len(config.jobs)} total "
        f"({sum(1 for j in config.jobs.values() if j.enabled)} enabled)"
    )
    print(
        f"  Targets: {len(config.targets)} configured "
        f"({sum(1 for t in config.targets.values() if t.enabled)} enabled)"
    )
    print(
        f"  Heartbeat: {'enabled' if config.heartbeat.enabled else 'disabled'}"
    )

    path_warnings: List[str] = list(warnings)
    for job in config.jobs.values():
        if job.job_type == "python" and job.python:
            script_path = expand_path(job.python, config.base_dir)
            if not script_path.is_file():
                prefix = "[WARN]" if not job.enabled else "[WARN-ENABLED]"
                path_warnings.append(
                    f"{prefix} job '{job.id}': Python script not found locally: {script_path}"
                )
            if job.venv:
                try:
                    resolve_python_interpreter(job.venv, config.base_dir)
                except Exception as exc:
                    prefix = "[WARN]" if not job.enabled else "[WARN-ENABLED]"
                    path_warnings.append(
                        f"{prefix} job '{job.id}': {exc}"
                    )

    if path_warnings:
        print("\nWarnings:")
        for w in path_warnings:
            print(f"  - {w}")
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="mycron",
        description="myCron: single-cron multiplexer for HTTP, Python, and CLI jobs",
    )
    parser.add_argument(
        "--version", action="version", version=f"myCron {__version__}"
    )
    parser.add_argument(
        "--config",
        type=Path,
        default=Path(__file__).resolve().parent / "config.jsonc",
        help="Path to config.jsonc (default: ./config.jsonc)",
    )
    parser.add_argument(
        "--internal-worker",
        dest="internal_worker",
        default=None,
        help=argparse.SUPPRESS,
    )
    sub = parser.add_subparsers(
        dest="subcommand",
        metavar="{tick,list,run,history,logs,test-target,validate}",
    )

    sub.add_parser("tick", help="Evaluate schedules and dispatch due jobs (cron mode)")

    sub.add_parser("list", help="Show configured jobs, last status, and next run")

    p_run = sub.add_parser("run", help="Run a single job interactively in the foreground")
    p_run.add_argument("job_id")
    p_run.add_argument(
        "--notify",
        action="store_true",
        help="Also send completion event to configured external targets (Discord/webhooks)",
    )
    p_run.add_argument(
        "--respect-jitter",
        action="store_true",
        help="Sleep job's configured jitter_sec before running",
    )

    p_hist = sub.add_parser("history", help="Show recent run history from SQLite")
    p_hist.add_argument("job_id", nargs="?", default=None)
    p_hist.add_argument("-n", "--limit", type=int, default=20)

    p_logs = sub.add_parser(
        "logs", aliases=["log"], help="Tail the latest log file for a job"
    )
    p_logs.add_argument("job_id")
    p_logs.add_argument("-n", "--lines", type=int, default=50)

    p_test = sub.add_parser(
        "test-target", help="Send a test notification to Discord/webhook target(s)"
    )
    p_test.add_argument("target_name", nargs="?", default=None)

    sub.add_parser("validate", help="Validate config.jsonc, .env, schedules, and paths")
    return parser


def main(argv: Optional[List[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    subcmd = args.subcommand or "tick"

    try:
        config, warnings = load_config(args.config)
    except ConfigError as exc:
        print(f"Configuration error: {exc}", file=sys.stderr)
        return 2

    apply_process_timezone(config)

    if args.internal_worker:
        return cmd_worker(config, args.internal_worker)
    if subcmd == "tick":
        return cmd_tick(config)
    if subcmd == "list":
        return cmd_list(config)
    if subcmd == "run":
        return cmd_run(
            config,
            args.job_id,
            notify=args.notify,
            respect_jitter=args.respect_jitter,
        )
    if subcmd == "history":
        return cmd_history(config, args.job_id, args.limit)
    if subcmd in ("logs", "log"):
        return cmd_logs(config, args.job_id, args.lines)
    if subcmd == "test-target":
        return cmd_test_target(config, args.target_name)
    if subcmd == "validate":
        return cmd_validate(config, warnings)

    parser.print_help()
    return 1


if __name__ == "__main__":
    sys.exit(main())
