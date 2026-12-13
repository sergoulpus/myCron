# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [2.1.1] - 2026-12-13

### Fixed
- **Expired & unreachable cron schedules no longer block `tick` or `list`** ([#1](https://github.com/sergoulpus/myCron/pull/1)):
  - `mycron.py tick` now catches `ValueError` when a job schedule has no future match, logs a `WARN` line to the scheduler log without altering the job's stored state, and continues evaluating subsequent jobs, daily maintenance, and heartbeats.
  - New jobs matching the current minute still dispatch even when that minute is their final scheduled run.
  - `mycron.py list` now shows `No match` in the `NEXT RUN` column instead of aborting.
- **Weekday Sunday (`7`) range normalization** ([#2](https://github.com/sergoulpus/myCron/pull/2)):
  - `CronSchedule` now normalizes day-of-week `7` to `0` (Sunday) *after* expanding ranges and steps, so `7-7` matches only Sunday (instead of all 7 days), stepped ranges like `1-7/2` preserve Sunday, and invalid descending ranges like `7-2` raise `ValueError`.
- **Long-term 6-field cron schedule lookup up to 2099** ([#2](https://github.com/sergoulpus/myCron/pull/2)):
  - `CronSchedule.next_run_after()` now searches through the schedule's last allowed year (`<= 2099`) rather than stopping 8 years ahead.

## [2.1.0] - 2026-12-05

### Added
- **Split Jobs & Settings Configuration**:
  - Jobs can now live in gitignored `jobs.jsonc` and/or modular `jobs.d/*.jsonc` files (accepting either `{"jobs": {...}}` or direct `{job_id: {...}}` maps), while inline `"jobs"` in `config.jsonc` remains supported for backwards compatibility.
  - Added gitignored `config.local.jsonc` support, deep-merged over `config.jsonc` for server-specific `settings`, `heartbeat`, and `targets` overrides so `git pull` updates never conflict with live server configs.
  - Added `jobs.example.jsonc` with verbose inline documentation and examples for `url`, `python`, and `command` jobs.
  - `validate` now lists all loaded override and job files.

### Changed
- `myCronBootstrap.sh` now checks `config.local.jsonc` then `config.jsonc` for `"timezone"` and always overrides `TZ` (so manual SSH runs on hosts that default `TZ=UTC` also log in the configured timezone).

## [2.0.1] - 2026-11-29

### Changed
- **Consistent `settings.timezone` across all logs & processes**:
  - `LocalFileSink` (`logs/scheduler-YYYY-MM-DD.log` and `logs/jobs/<job>/YYYY-MM-DD.log`) now formats timestamps and performs daily log rollover in the configured `settings.timezone`.
  - `myCronBootstrap.sh` reads `"timezone"` from `config.jsonc` and exports `TZ` so `logs/bootstrap-YYYY-MM.log` matches `settings.timezone`.
  - `mycron.py` propagates `settings.timezone` to `os.environ["TZ"]` (and `time.tzset()` on POSIX) so child commands and scripts inherit the configured timezone unless overridden.
  - Added fixed offset (`+02:00`, `-05:00`) and `"UTC"` fallback support in `SettingsConfig.get_tzinfo()`.
- Added `log` as a CLI alias for `logs` (`./mycron.py log <job_id>`), and hid internal `_worker` from CLI subcommand usage lists.

## [2.0.0] - 2026-11-29

### Added
- **Clean-slate Python 3 rewrite** using 100% standard library modules (zero external `pip` dependencies).
- **Multi-type job runners**:
  - `url` runner with HTTP method/headers/body, `expect_status`, and automatic `user:pass@host` Basic Auth header handling.
  - `python` runner with per-job `venv` interpreter discovery, `args`, automatic `cwd` resolution, and `env` overrides.
  - `command` runner supporting shell command strings and argv lists.
- **Detached parallel worker architecture**: `mycron.py tick` evaluates schedules and spawns detached `_worker` processes so the master cron script exits in `< 0.2s` and never skips minute ticks.
- **Cross-platform per-job overlap locks** (`fcntl.flock` on POSIX, `msvcrt.locking` on Windows) preventing concurrent duplicate runs.
- **Process-group hard timeouts**: terminates entire subprocess trees on timeout.
- **Retries, jitter, and output assertions** (`retries`, `retry_delay_sec`, `jitter_sec`, `expect_contains`, `fail_if_contains`).
- **SQLite WAL state & run history** (`data/mycron.db`) tracking consecutive failure streaks, durations, and daily pruning.
- **Pluggable parallel notification sinks** (`mycron/sinks/`):
  - Optional `discord` webhook sink with color-coded embeds, HTML-to-text output cleaning, `429` rate-limit retry, anti-spam error throttling, and automatic `recovered` notifications.
  - Optional generic JSON `webhook` sink.
- **Optional Dead-Man's Switch** (`heartbeat`) supporting periodic HTTP pings (e.g., Healthchecks.io / Uptime Kuma).
- **JSONC + `.env` configuration** (`config.jsonc`) with string-safe comment stripping and `${ENV_VAR:-default}` interpolation.
- **Interactive SSH CLI**: `tick`, `list`, `run`, `history`, `logs`, `test-target`, and `validate`.
- **Comprehensive automated test suite** (`tests/test_mycron.py`) and complete documentation (`README.md`, `CHANGELOG.md`, `PLANNED.md`).

### Removed
- Legacy PHP 7.0 (`myCron.php`, `long.php`) and Composer/Monolog (`composer.json`, `vendor/`) implementation.

## [1.0.0] - Legacy PHP Prototype
- Initial single-cron PHP 7.0 multiplexer supporting sequential `curl` HTTP jobs via `jobs.json`.
