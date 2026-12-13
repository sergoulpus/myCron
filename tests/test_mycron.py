"""Comprehensive automated tests for myCron v2."""

from __future__ import annotations

import base64
import json
import os
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT_DIR))

from mycron.config import ConfigError, SettingsConfig, load_config, strip_jsonc  # noqa: E402
from mycron.heartbeat import maybe_send_heartbeat  # noqa: E402
from mycron.locks import JobLock, probe_locked  # noqa: E402
from mycron.runner import execute_job, resolve_python_interpreter  # noqa: E402
from mycron.schedule import CronSchedule  # noqa: E402
from mycron.sinks import SinkDispatcher  # noqa: E402
from mycron.sinks.base import JobEvent, clean_output_snippet  # noqa: E402
from mycron.sinks.file_sink import LocalFileSink  # noqa: E402
from mycron.store import StateStore  # noqa: E402


class TestConfigAndJsonc(unittest.TestCase):
    def test_strip_jsonc_preserves_urls_and_strips_comments_and_commas(self) -> None:
        raw = """
        {
            // top comment
            "url": "https://user:pass@example.com/path//sub/*keep*/",
            /* multi
               line comment */
            "arr": [1, 2,],
        }
        """
        parsed = json.loads(strip_jsonc(raw))
        self.assertEqual(
            parsed["url"], "https://user:pass@example.com/path//sub/*keep*/"
        )
        self.assertEqual(parsed["arr"], [1, 2])

    def test_dotenv_interpolation_and_optional_targets(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            (tmp_path / ".env").write_text(
                "MY_TOKEN=secret123\n# comment\nQUOTED='hello world'\n",
                encoding="utf-8",
            )
            (tmp_path / "config.jsonc").write_text(
                """
                {
                    "settings": {"default_timeout_sec": 30},
                    "jobs": {
                        "sample": {
                            "enabled": true,
                            "schedule": "*/5 * * * *",
                            "command": "echo ${MY_TOKEN} ${UNSET_VAR:-fallback}"
                        }
                    }
                }
                """,
                encoding="utf-8",
            )
            cfg, warnings = load_config(tmp_path / "config.jsonc")
            self.assertEqual(warnings, [])
            self.assertEqual(cfg.targets, {})
            self.assertEqual(cfg.jobs["sample"].command, "echo secret123 fallback")

    def test_missing_required_env_on_enabled_target_raises(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            (tmp_path / "config.jsonc").write_text(
                """
                {
                    "targets": {
                        "disc": {
                            "type": "discord",
                            "enabled": true,
                            "webhook_url": "${MISSING_WEBHOOK}"
                        }
                    },
                    "jobs": {}
                }
                """,
                encoding="utf-8",
            )
            with self.assertRaises(ConfigError):
                load_config(tmp_path / "config.jsonc")

    def test_split_config_local_override_jobs_file_and_jobs_dir(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            (tmp_path / "config.jsonc").write_text(
                (ROOT_DIR / "config.jsonc").read_text(encoding="utf-8"),
                encoding="utf-8",
            )
            (tmp_path / "config.local.jsonc").write_text(
                """
                {
                    "settings": {"timezone": "+02:00"},
                    "targets": {
                        "discord_alerts": {
                            "enabled": true,
                            "webhook_url": "https://example.com/hook"
                        }
                    }
                }
                """,
                encoding="utf-8",
            )
            (tmp_path / "jobs.jsonc").write_text(
                (ROOT_DIR / "jobs.example.jsonc").read_text(encoding="utf-8"),
                encoding="utf-8",
            )
            jobs_d = tmp_path / "jobs.d"
            jobs_d.mkdir()
            (jobs_d / "extra.jsonc").write_text(
                """
                {
                    "direct_job": {
                        "enabled": true,
                        "schedule": "*/10 * * * *",
                        "command": "echo hi"
                    }
                }
                """,
                encoding="utf-8",
            )
            cfg, _ = load_config(tmp_path / "config.jsonc")
            self.assertEqual(cfg.settings.timezone, "+02:00")
            self.assertTrue(cfg.targets["discord_alerts"].enabled)
            self.assertIn("example_http", cfg.jobs)
            self.assertIn("example_python", cfg.jobs)
            self.assertIn("example_command", cfg.jobs)
            self.assertIn("direct_job", cfg.jobs)

            # Duplicate job_id across jobs.d must raise ConfigError
            (jobs_d / "dup.jsonc").write_text(
                '{"direct_job": {"schedule": "* * * * *", "command": "echo dup"}}',
                encoding="utf-8",
            )
            with self.assertRaises(ConfigError):
                load_config(tmp_path / "config.jsonc")


class TestCronSchedule(unittest.TestCase):
    def test_exact_minute_boundaries_no_off_by_one(self) -> None:
        every_1 = CronSchedule("*/1 * * * *")
        t0 = datetime(2026, 11, 29, 12, 0, 0)
        self.assertTrue(every_1.matches(t0))
        self.assertEqual(every_1.next_run_after(t0), datetime(2026, 11, 29, 12, 1, 0))

        every_5 = CronSchedule("*/5 * * * *")
        self.assertTrue(every_5.matches(datetime(2026, 11, 29, 12, 0, 0)))
        self.assertEqual(
            every_5.next_run_after(datetime(2026, 11, 29, 12, 0, 0)),
            datetime(2026, 11, 29, 12, 5, 0),
        )
        self.assertEqual(
            every_5.next_run_after(datetime(2026, 11, 29, 12, 4, 0)),
            datetime(2026, 11, 29, 12, 5, 0),
        )

    def test_sunday_alias_is_normalized_after_range_expansion(self) -> None:
        sunday = datetime(2026, 12, 13)
        schedule = CronSchedule("0 0 * * 7-7")
        self.assertTrue(schedule.matches(sunday))
        self.assertEqual(schedule.next_run_after(sunday), sunday + timedelta(days=7))
        self.assertEqual(CronSchedule("0 0 * * 5-7").dows, {5, 6, 0})
        self.assertEqual(CronSchedule("0 0 * * 1-7/2").dows, {1, 3, 5, 0})
        self.assertEqual(CronSchedule("0 0 * * 0-6/2").dows, {0, 2, 4, 6})
        with self.assertRaises(ValueError):
            CronSchedule("0 0 * * 7-2")

    def test_next_run_searches_through_last_supported_year(self) -> None:
        schedule = CronSchedule("0 0 1 1 * 2040,2099")
        self.assertEqual(schedule.next_run_after(datetime(2026, 12, 13)), datetime(2040, 1, 1))
        self.assertEqual(schedule.next_run_after(datetime(2040, 1, 1)), datetime(2099, 1, 1))
        with self.assertRaises(ValueError):
            schedule.next_run_after(datetime(2099, 1, 1))

    def test_macros_names_sunday_7_and_dom_dow_or(self) -> None:
        daily = CronSchedule("@daily")
        self.assertEqual(
            daily.next_run_after(datetime(2026, 11, 29, 23, 59, 0)),
            datetime(2026, 11, 30, 0, 0, 0),
        )
        sun7 = CronSchedule("0 9 * * 7")
        # 2026-11-29 is Sunday
        self.assertTrue(sun7.matches(datetime(2026, 11, 29, 9, 0, 0)))
        self.assertFalse(sun7.matches(datetime(2026, 11, 30, 9, 0, 0)))

        # Both DOM and DOW restricted -> POSIX OR semantics
        dom_or_dow = CronSchedule("0 8 15 * MON")
        self.assertTrue(dom_or_dow.matches(datetime(2026, 11, 30, 8, 0, 0)))  # Monday
        self.assertTrue(dom_or_dow.matches(datetime(2026, 11, 15, 8, 0, 0)))  # 15th (Sunday)
        self.assertFalse(dom_or_dow.matches(datetime(2026, 11, 17, 8, 0, 0)))


class _MockState:
    def __init__(self) -> None:
        self.flaky_calls = 0
        self.discord_payloads: list = []
        self.discord_user_agents: list = []
        self.heartbeat_hits = 0
        self.fail_webhook = False


def _make_handler(state: _MockState):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args) -> None:  # noqa: A002
            return

        def do_GET(self) -> None:  # noqa: N802
            if self.path == "/auth":
                expected = base64.b64encode(b"alice:s3cr3t").decode("ascii")
                if self.headers.get("Authorization") == f"Basic {expected}":
                    self.send_response(200)
                    self.end_headers()
                    self.wfile.write(b"[DONE] authed ok")
                else:
                    self.send_response(401)
                    self.end_headers()
                    self.wfile.write(b"Unauthorized")
            elif self.path == "/flaky":
                state.flaky_calls += 1
                if state.flaky_calls == 1:
                    self.send_response(500)
                    self.end_headers()
                    self.wfile.write(b"Temporary 500")
                else:
                    self.send_response(200)
                    self.end_headers()
                    self.wfile.write(b"[DONE] recovered on retry")
            elif self.path == "/silent-fail":
                self.send_response(200)
                self.end_headers()
                self.wfile.write(b"<div>Fatal error: db down</div>")
            elif self.path == "/hb":
                state.heartbeat_hits += 1
                self.send_response(200)
                self.end_headers()
                self.wfile.write(b"OK")
            else:
                self.send_response(200)
                self.end_headers()
                self.wfile.write(b"ok")

        def do_POST(self) -> None:  # noqa: N802
            length = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(length).decode("utf-8", errors="replace")
            if self.path == "/discord":
                state.discord_user_agents.append(self.headers.get("User-Agent", ""))
                state.discord_payloads.append(json.loads(raw))
                self.send_response(204)
                self.end_headers()
            elif self.path == "/broken":
                self.send_response(500)
                self.end_headers()
                self.wfile.write(b"broken")

    return Handler


class TestRunnersLocksAndSinks(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.mock_state = _MockState()
        cls.server = ThreadingHTTPServer(
            ("127.0.0.1", 0), _make_handler(cls.mock_state)
        )
        cls.port = cls.server.server_address[1]
        cls.thread = threading.Thread(target=cls.server.serve_forever, daemon=True)
        cls.thread.start()

    @classmethod
    def tearDownClass(cls) -> None:
        cls.server.shutdown()
        cls.server.server_close()

    def test_url_basic_auth_retries_and_assertions(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            (tmp_path / "config.jsonc").write_text(
                json.dumps(
                    {
                        "jobs": {
                            "auth_job": {
                                "schedule": "* * * * *",
                                "url": f"http://alice:s3cr3t@127.0.0.1:{self.port}/auth",
                                "expect_contains": ["[DONE]"],
                            },
                            "flaky_job": {
                                "schedule": "* * * * *",
                                "url": f"http://127.0.0.1:{self.port}/flaky",
                                "retries": 1,
                                "retry_delay_sec": 0.05,
                                "expect_contains": ["[DONE]"],
                            },
                            "silent_job": {
                                "schedule": "* * * * *",
                                "url": f"http://127.0.0.1:{self.port}/silent-fail",
                                "fail_if_contains": ["Fatal error"],
                            },
                        }
                    }
                ),
                encoding="utf-8",
            )
            cfg, _ = load_config(tmp_path / "config.jsonc")

            auth_res = execute_job(cfg.jobs["auth_job"], tmp_path, {})
            self.assertEqual(auth_res.status, "ok")
            self.assertEqual(auth_res.exit_code, 200)

            self.mock_state.flaky_calls = 0
            flaky_res = execute_job(cfg.jobs["flaky_job"], tmp_path, {})
            self.assertEqual(flaky_res.status, "ok")
            self.assertEqual(flaky_res.attempts, 2)

            silent_res = execute_job(cfg.jobs["silent_job"], tmp_path, {})
            self.assertEqual(silent_res.status, "error")
            self.assertIn("fail_if_contains", silent_res.error_message)

    def test_python_venv_cwd_args_and_hard_timeout(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            script_dir = tmp_path / "scripts"
            script_dir.mkdir()
            (script_dir / "worker.py").write_text(
                "import os, sys\nprint(os.getcwd())\nprint('ARGS=' + ','.join(sys.argv[1:]))\nprint('FLAG=' + os.environ.get('MY_FLAG', ''))\n",
                encoding="utf-8",
            )
            (script_dir / "slow.py").write_text(
                "import time\nprint('starting', flush=True)\ntime.sleep(30)\n",
                encoding="utf-8",
            )
            # Simulate a venv layout pointing to sys.executable's directory or fake bin
            fake_venv = tmp_path / "fake_venv"
            if os.name == "nt":
                (fake_venv / "Scripts").mkdir(parents=True)
                (fake_venv / "Scripts" / "python.exe").write_text("", encoding="utf-8")
                resolved = resolve_python_interpreter(str(fake_venv), tmp_path)
                self.assertTrue(resolved.endswith("python.exe"))
            else:
                (fake_venv / "bin").mkdir(parents=True)
                (fake_venv / "bin" / "python3").write_text("", encoding="utf-8")
                resolved = resolve_python_interpreter(str(fake_venv), tmp_path)
                self.assertTrue(resolved.endswith("python3"))

            (tmp_path / "config.jsonc").write_text(
                json.dumps(
                    {
                        "jobs": {
                            "py_ok": {
                                "schedule": "* * * * *",
                                "python": "scripts/worker.py",
                                "args": ["--days", "7"],
                                "env": {"MY_FLAG": "42"},
                                "timeout_sec": 10,
                            },
                            "py_timeout": {
                                "schedule": "* * * * *",
                                "python": "scripts/slow.py",
                                "timeout_sec": 1,
                            },
                            "cmd_ok": {
                                "schedule": "* * * * *",
                                "command": f'"{sys.executable}" -c "print(\'cmd_works\')"',
                                "timeout_sec": 10,
                            },
                        }
                    }
                ),
                encoding="utf-8",
            )
            cfg, _ = load_config(tmp_path / "config.jsonc")

            py_res = execute_job(cfg.jobs["py_ok"], tmp_path, {})
            self.assertEqual(py_res.status, "ok")
            self.assertIn(str(script_dir.resolve()), py_res.output)
            self.assertIn("ARGS=--days,7", py_res.output)
            self.assertIn("FLAG=42", py_res.output)

            t_start = time.monotonic()
            slow_res = execute_job(cfg.jobs["py_timeout"], tmp_path, {})
            elapsed = time.monotonic() - t_start
            self.assertEqual(slow_res.status, "timeout")
            self.assertLess(elapsed, 6.0)

            cmd_res = execute_job(cfg.jobs["cmd_ok"], tmp_path, {})
            self.assertEqual(cmd_res.status, "ok")
            self.assertIn("cmd_works", cmd_res.output)

    def test_overlap_lock_prevents_concurrent_run(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            locks_dir = Path(tmp) / "locks"
            lock1 = JobLock(locks_dir, "sync_job")
            self.assertTrue(lock1.try_acquire())
            try:
                locked, meta = probe_locked(locks_dir, "sync_job")
                self.assertTrue(locked)
                self.assertIsNotNone(meta)
                assert meta is not None
                self.assertEqual(meta["pid"], os.getpid())

                lock2 = JobLock(locks_dir, "sync_job")
                self.assertFalse(lock2.try_acquire())
            finally:
                lock1.release()

            locked_after, _ = probe_locked(locks_dir, "sync_job")
            self.assertFalse(locked_after)

    def test_store_throttling_recovery_and_discord_parallel_isolation(self) -> None:
        self.mock_state.discord_payloads.clear()
        self.mock_state.discord_user_agents.clear()
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            (tmp_path / "config.jsonc").write_text(
                json.dumps(
                    {
                        "targets": {
                            "discord_alerts": {
                                "type": "discord",
                                "enabled": True,
                                "webhook_url": f"http://127.0.0.1:{self.port}/discord",
                                "events": ["error", "timeout", "recovered"],
                                "throttle_repeat_errors_min": 60,
                            },
                            "broken_hook": {
                                "type": "webhook",
                                "enabled": True,
                                "webhook_url": f"http://127.0.0.1:{self.port}/broken",
                                "events": ["error", "recovered"],
                                "throttle_repeat_errors_min": 0,
                            },
                        },
                        "jobs": {
                            "j1": {
                                "schedule": "* * * * *",
                                "command": "echo hi",
                            }
                        },
                    }
                ),
                encoding="utf-8",
            )
            cfg, _ = load_config(tmp_path / "config.jsonc")
            store = StateStore(tmp_path / "data" / "mycron.db")
            file_sink = LocalFileSink(tmp_path / "logs")
            dispatcher = SinkDispatcher(cfg, file_sink, store)
            job = cfg.jobs["j1"]

            # Failure #1 -> sent to Discord
            consec1, prior1, was_fail1 = store.record_finish(
                "j1",
                trigger="cron",
                started_at=100.0,
                finished_at=101.0,
                duration_ms=1000,
                status="error",
                attempts=1,
                exit_code=1,
                error_message="boom 1",
                output_tail="<div><strong>Fail 1</strong></div>",
            )
            self.assertEqual((consec1, prior1, was_fail1), (1, 0, False))
            dispatcher.dispatch(
                JobEvent(
                    event_type="error",
                    job_id="j1",
                    job_type="command",
                    schedule="* * * * *",
                    trigger="cron",
                    started_at=100.0,
                    finished_at=101.0,
                    duration_ms=1000,
                    attempts=1,
                    max_attempts=1,
                    exit_code=1,
                    error_message="boom 1",
                    output="<div><strong>Fail 1</strong></div>",
                    consecutive_failures=consec1,
                    prior_failures=prior1,
                ),
                job,
                was_failing=was_fail1,
            )
            self.assertEqual(len(self.mock_state.discord_payloads), 1)
            self.assertEqual(self.mock_state.discord_user_agents[0], "myCron/2.0")
            embed = self.mock_state.discord_payloads[0]["embeds"][0]
            self.assertIn("Fail 1", embed["description"])
            self.assertNotIn("<div>", embed["description"])

            # Failure #2 immediately -> throttled by discord_alerts (60m), still logged locally
            consec2, prior2, was_fail2 = store.record_finish(
                "j1",
                trigger="cron",
                started_at=160.0,
                finished_at=161.0,
                duration_ms=1000,
                status="error",
                attempts=1,
                exit_code=1,
                error_message="boom 2",
                output_tail="Fail 2",
            )
            self.assertEqual(consec2, 2)
            dispatcher.dispatch(
                JobEvent(
                    event_type="error",
                    job_id="j1",
                    job_type="command",
                    schedule="* * * * *",
                    trigger="cron",
                    started_at=160.0,
                    finished_at=161.0,
                    duration_ms=1000,
                    attempts=1,
                    max_attempts=1,
                    exit_code=1,
                    error_message="boom 2",
                    output="Fail 2",
                    consecutive_failures=consec2,
                    prior_failures=prior2,
                ),
                job,
                was_failing=was_fail2,
            )
            self.assertEqual(len(self.mock_state.discord_payloads), 1)

            # Recovery -> emits "recovered" embed with prior_failures=2
            consec3, prior3, was_fail3 = store.record_finish(
                "j1",
                trigger="cron",
                started_at=220.0,
                finished_at=221.0,
                duration_ms=1000,
                status="ok",
                attempts=1,
                exit_code=0,
                error_message="",
                output_tail="all good",
            )
            self.assertEqual((consec3, prior3, was_fail3), (0, 2, True))
            dispatcher.dispatch(
                JobEvent(
                    event_type="ok",
                    job_id="j1",
                    job_type="command",
                    schedule="* * * * *",
                    trigger="cron",
                    started_at=220.0,
                    finished_at=221.0,
                    duration_ms=1000,
                    attempts=1,
                    max_attempts=1,
                    exit_code=0,
                    error_message="",
                    output="all good",
                    consecutive_failures=consec3,
                    prior_failures=prior3,
                ),
                job,
                was_failing=was_fail3,
            )
            self.assertEqual(len(self.mock_state.discord_payloads), 2)
            rec_embed = self.mock_state.discord_payloads[1]["embeds"][0]
            self.assertIn("RECOVERED", rec_embed["title"])

            # Verify local job log contains all 3 runs even when broken_hook failed
            job_logs = list((tmp_path / "logs" / "jobs" / "j1").glob("*.log"))
            self.assertEqual(len(job_logs), 1)
            log_text = job_logs[0].read_text(encoding="utf-8")
            self.assertIn("boom 1", log_text)
            self.assertIn("boom 2", log_text)
            self.assertIn("all good", log_text)

    def test_heartbeat_interval(self) -> None:
        self.mock_state.heartbeat_hits = 0
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            (tmp_path / "config.jsonc").write_text(
                json.dumps(
                    {
                        "heartbeat": {
                            "enabled": True,
                            "url": f"http://127.0.0.1:{self.port}/hb",
                            "interval_min": 5,
                        },
                        "jobs": {},
                    }
                ),
                encoding="utf-8",
            )
            cfg, _ = load_config(tmp_path / "config.jsonc")
            store = StateStore(tmp_path / "data" / "mycron.db")
            self.assertTrue(
                maybe_send_heartbeat(cfg.heartbeat, store, lambda m: None, now_ts=1000.0)
            )
            self.assertFalse(
                maybe_send_heartbeat(cfg.heartbeat, store, lambda m: None, now_ts=1100.0)
            )
            self.assertTrue(
                maybe_send_heartbeat(cfg.heartbeat, store, lambda m: None, now_ts=1300.0)
            )
            self.assertEqual(self.mock_state.heartbeat_hits, 2)

    def test_expired_schedules_do_not_block_other_jobs(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            config = root / "config.jsonc"
            expired = {"schedule": "0 0 1 1 * 2000", "command": "echo expired"}
            jobs = {
                "expired_new": expired,
                "expired_existing": expired,
                "later": {"schedule": "@hourly", "command": "echo later"},
            }
            config.write_text(json.dumps({"jobs": jobs}), encoding="utf-8")
            store = StateStore(root / "data" / "mycron.db")
            previous = int(time.time()) - 60
            store.mark_dispatched("expired_existing", previous)
            cli = [sys.executable, str(ROOT_DIR / "mycron.py"), "--config", str(config)]

            # Hold the lock so a due job records a skip without spawning a worker.
            store.mark_dispatched("later", previous - 7200)
            lock = JobLock(root / "data" / "locks", "later")
            self.assertTrue(lock.try_acquire())
            try:
                tick = subprocess.run(cli + ["tick"], capture_output=True, text=True, timeout=5)
            finally:
                lock.release()
            self.assertEqual(tick.returncode, 0, tick.stderr)
            self.assertIsNone(store.get_job_state("expired_new"))
            self.assertEqual(store.get_job_state("expired_existing")["last_scheduled_at"], previous)
            self.assertEqual(store.get_job_state("later")["last_status"], "skipped")

            listing = subprocess.run(cli + ["list"], capture_output=True, text=True, timeout=5)
            self.assertEqual(listing.returncode, 0, listing.stderr)
            self.assertEqual(listing.stdout.count("No match"), 2)
            self.assertIn("later", listing.stdout)

    def test_detached_tick_to_worker_end_to_end(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            marker = tmp_path / "worker_ran.txt"
            (tmp_path / "write_marker.py").write_text(
                f"from pathlib import Path\nPath({str(marker)!r}).write_text('ok', encoding='utf-8')\nprint('done')\n",
                encoding="utf-8",
            )
            (tmp_path / "config.jsonc").write_text(
                json.dumps(
                    {
                        "jobs": {
                            "every_min": {
                                "enabled": True,
                                "schedule": "* * * * *",
                                "python": "write_marker.py",
                                "timeout_sec": 15,
                            }
                        }
                    }
                ),
                encoding="utf-8",
            )
            res = subprocess.run(
                [
                    sys.executable,
                    str(ROOT_DIR / "mycron.py"),
                    "--config",
                    str(tmp_path / "config.jsonc"),
                    "tick",
                ],
                capture_output=True,
                text=True,
                timeout=5,
                check=False,
            )
            self.assertEqual(res.returncode, 0, msg=res.stderr)

            deadline = time.monotonic() + 8.0
            while time.monotonic() < deadline and not marker.is_file():
                time.sleep(0.1)
            self.assertTrue(marker.is_file(), "Detached worker did not write marker")

            # Wait briefly for worker to release SQLite/log handles
            store = StateStore(tmp_path / "data" / "mycron.db")
            deadline = time.monotonic() + 5.0
            st = None
            while time.monotonic() < deadline:
                st = store.get_job_state("every_min")
                if st and st.get("last_status") == "ok":
                    break
                time.sleep(0.1)
            self.assertIsNotNone(st)
            assert st is not None
            self.assertEqual(st["last_status"], "ok")


class TestHtmlSnippetAndLineEndings(unittest.TestCase):
    def test_file_sink_respects_configured_timezone_for_timestamps_and_rollover(self) -> None:
        self.assertEqual(
            SettingsConfig(timezone="+02:00").get_tzinfo(),
            timezone(timedelta(hours=2)),
        )
        utc_ts = datetime(2026, 11, 29, 22, 30, 0, tzinfo=timezone.utc).timestamp()
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            plus5 = LocalFileSink(tmp_path / "logs_p5", tz=timezone(timedelta(hours=5)))
            minus7 = LocalFileSink(tmp_path / "logs_m7", tz=timezone(timedelta(hours=-7)))
            ev = JobEvent(
                event_type="ok",
                job_id="tz_job",
                job_type="command",
                schedule="* * * * *",
                trigger="cron",
                started_at=utc_ts,
                finished_at=utc_ts,
                duration_ms=10,
                attempts=1,
                max_attempts=1,
                exit_code=0,
                error_message="",
                output="hello tz",
            )
            plus5.send(ev)
            minus7.send(ev)

            p5_file = tmp_path / "logs_p5" / "jobs" / "tz_job" / "2026-11-30.log"
            m7_file = tmp_path / "logs_m7" / "jobs" / "tz_job" / "2026-11-29.log"
            self.assertTrue(p5_file.is_file())
            self.assertTrue(m7_file.is_file())
            self.assertIn("[2026-11-30 03:30:00]", p5_file.read_text(encoding="utf-8"))
            self.assertIn("[2026-11-29 15:30:00]", m7_file.read_text(encoding="utf-8"))

    def test_log_alias_and_hidden_worker_subcommand(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            (tmp_path / "config.jsonc").write_text(
                '{"settings": {"timezone": "+02:00"}, "jobs": {"j1": {"schedule": "* * * * *", "command": "echo ok"}}}',
                encoding="utf-8",
            )
            job_log_dir = tmp_path / "logs" / "jobs" / "j1"
            job_log_dir.mkdir(parents=True)
            (job_log_dir / "2026-11-29.log").write_text("line1\nline2\n", encoding="utf-8")

            res_ok = subprocess.run(
                [sys.executable, str(ROOT_DIR / "mycron.py"), "--config", str(tmp_path / "config.jsonc"), "log", "j1"],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(res_ok.returncode, 0, msg=res_ok.stderr)
            self.assertIn("line2", res_ok.stdout)

            res_bad = subprocess.run(
                [sys.executable, str(ROOT_DIR / "mycron.py"), "--config", str(tmp_path / "config.jsonc"), "bogus"],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertNotEqual(res_bad.returncode, 0)
            self.assertNotIn("_worker", res_bad.stderr)

    def test_clean_output_snippet_strips_html_and_escapes_backticks(self) -> None:
        raw = "<div><strong>[INIT]</strong> Hello &amp; ```code```</div><div>Done</div>"
        cleaned = clean_output_snippet(raw, 200)
        self.assertIn("[INIT] Hello & ` ` `code` ` `", cleaned)
        self.assertIn("Done", cleaned)
        self.assertNotIn("<div>", cleaned)

    def test_all_project_files_use_unix_lf_line_endings(self) -> None:
        files_to_check = [
            ROOT_DIR / "myCronBootstrap.sh",
            ROOT_DIR / "mycron.py",
            ROOT_DIR / "config.jsonc",
            ROOT_DIR / "jobs.example.jsonc",
            ROOT_DIR / ".gitignore",
            ROOT_DIR / ".gitattributes",
            ROOT_DIR / ".env.example",
            ROOT_DIR / "README.md",
            ROOT_DIR / "CHANGELOG.md",
            ROOT_DIR / "PLANNED.md",
        ]
        files_to_check.extend((ROOT_DIR / "mycron").rglob("*.py"))
        files_to_check.extend((ROOT_DIR / "tests").rglob("*.py"))
        for fpath in files_to_check:
            data = fpath.read_bytes()
            self.assertNotIn(
                b"\r\n", data, msg=f"CRLF detected in {fpath.relative_to(ROOT_DIR)}"
            )


if __name__ == "__main__":
    unittest.main()
