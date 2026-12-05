# myCron

**Turn a single `* * * * *` shared-hosting cron slot into a full parallel task scheduler** for HTTP URLs, Python scripts (with per-job `venv`), and shell commands — built with **100% Python 3 standard library (zero `pip` dependencies)**.

> Many shared hosting / virtual-host plans only give you **one** cron job (or restrict how many crons you can create). `myCron` runs from that single master `* * * * *` entry, checks your declarative `config.jsonc` every minute, and spawns due jobs safely in parallel background workers with file locks, timeouts, retries, SQLite history, and optional Discord webhook logging.

---

## Key Features

- **Zero External Dependencies**: Runs directly on your host's system `python3` (Python 3.8+) with no `pip install` or root access required.
- **Three Job Types**:
  - **`url`** — HTTP/HTTPS endpoints (with optional method, headers, body, expected HTTP codes, and automatic `https://user:pass@host` Basic Auth).
  - **`python`** — Python scripts with optional per-job `"venv"`, `"args"`, `"cwd"` (defaults to the script's directory), and `"env"`.
  - **`command`** — Arbitrary shell commands or pipelines (`bash -c` or argv list) with `"cwd"` and `"env"`.
- **Fast Non-Blocking Dispatcher (`< 0.2s`)**: Spawns due jobs as detached worker processes (`_worker`) so long-running tasks never block the master cron or cause your host to skip the next minute tick.
- **Per-Job Overlap Protection**: Non-blocking kernel file locks (`fcntl.flock` on Linux, `msvcrt.locking` on Windows) prevent duplicate runs if a slow job exceeds its schedule interval.
- **Process-Group Hard Timeouts**: Terminates the entire child process tree (`SIGTERM` -> `SIGKILL` / `taskkill /T /F`) on timeout so orphan processes never pile up.
- **Retries, Output Assertions & Jitter**:
  - Automatic retries (`retries`, `retry_delay_sec`) for transient network glitches.
  - Output assertions (`expect_contains`, `fail_if_contains`) to catch silent `HTTP 200` PHP/script failures.
  - Optional `jitter_sec` to stagger jobs sharing the same `*/5` boundary.
- **SQLite History & Smart State (`data/mycron.db`)**: Tracks consecutive failure streaks, run durations, and run history in WAL-mode SQLite.
- **Optional Parallel Notification Targets**:
  - Built-in **Discord Webhook** sink (color-coded embeds, HTML-to-text output cleanup, anti-spam error throttling, automatic `✅ RECOVERED` alerts, and `429` rate-limit handling).
  - Generic JSON **`webhook`** sink + clean `BaseSink` plugin interface for adding Telegram, Slack, ntfy, or email later.
  - Completely optional — leave `"targets"` disabled or empty to log locally only.
- **Optional Dead-Man's Switch**: Pings Healthchecks.io or Uptime Kuma on a configurable interval so you are alerted externally if your host's cron ever stops ticking.
- **JSONC Config + `.env` Secrets**: Supports `//` / `/* */` comments in `config.jsonc` and `${SECRET_VAR}` interpolation from `.env` so credentials never end up in Git.

---

## Architecture

```mermaid
flowchart TD
    Host["Hosting Master Cron (* * * * *)"] --> Boot["myCronBootstrap.sh (< 0.2s)"]
    Boot --> Tick["mycron.py tick (Dispatcher)"]
    Tick -->|"Every N min (optional)"| HB["Dead-Man's Switch Ping"]
    Tick -->|"Check config.jsonc + SQLite"| Due{"Due & Unlocked?"}
    Due -->|"Locked (still running)"| Skip["Record 'skipped' & notify sinks"]
    Due -->|"Due & free"| Worker["Spawn detached: mycron.py _worker <job_id>"]
    Worker --> Lock["Acquire flock (data/locks/<job_id>.lock)"]
    Lock --> Jitter["Optional jitter_sec sleep"]
    Jitter --> Run["Execute URL / Python (venv) / Command\n(with PGID timeout, retries, & assertions)"]
    Run --> DB["Update SQLite data/mycron.db"]
    DB --> Fan["Parallel Sink Fan-Out"]
    Fan --> File["LocalFileSink (logs/)"]
    Fan --> Discord["DiscordWebhookSink (Optional)"]
    Fan --> Webhook["GenericWebhookSink (Optional)"]
```

---

## Quick Start (General Shared Hosting / Virtual Host)

These steps work on virtually any Linux shared hosting / vhost provider (**cPanel, Plesk, DirectAdmin, Hostinger, Hetzner Webhosting, Zone.ee**, etc.) that provides SSH + Python 3 + at least 1 cron slot.

### 1. Place `myCron` Outside Your Web Root

Never put `myCron` inside `public_html/`, `htdocs/`, or `www/` — keep `config.jsonc`, `.env`, `data/`, and `logs/` unreachable from the public internet.

```bash
# Connect via SSH to your hosting account and go to your domain/home folder (above public_html/htdocs)
cd ~/my-domain-folder
git clone https://github.com/sergoulpus/myCron.git
cd myCron

chmod +x myCronBootstrap.sh mycron.py
cp .env.example .env
chmod 600 .env
```

### 2. Verify Python 3 Path

```bash
which python3
python3 --version   # Requires Python 3.8+
```

If your host puts `python3` in a non-standard location (e.g., `/usr/local/bin/python3` or `/opt/alt/python311/bin/python3`), either edit `PYTHON=` in `myCronBootstrap.sh` or pass `PYTHON=/path/to/python3` in your cron command.

### 3. Configure Settings, Secrets, and Jobs

- Copy `jobs.example.jsonc` to `jobs.jsonc` (`cp jobs.example.jsonc jobs.jsonc`) and define your jobs — or split them into multiple files inside `jobs.d/*.jsonc`.
- Optionally create `config.local.jsonc` to override `settings` (like `"timezone": "Europe/Tallinn"`), `heartbeat`, or `targets` without modifying tracked files.
- Edit `.env` to add any API passwords, Discord webhook URLs, or heartbeat URLs.
- Both `config.local.jsonc`, `jobs.jsonc`, `jobs.d/*.jsonc`, and `.env` are gitignored so `git pull` updates never conflict with your live server setup.

Validate before enabling cron:

```bash
./mycron.py validate
./mycron.py run example_command
./mycron.py list
```

### 4. Add the Single Master Cron Job

In your hosting control panel's **Cron Jobs** / **Scheduled Tasks** screen (or `crontab -e`), add **one** entry running every minute:

```cron
* * * * * /absolute/path/to/myCron/myCronBootstrap.sh >/dev/null 2>&1
```

*(Omit `>/dev/null 2>&1` if you set `"exit_nonzero_on_error": true` in `config.jsonc` and want your hosting provider to email you whenever a job fails.)*

---

## Detailed Example: Zone.ee (`Zone Virtuaalserver`) Setup

Zone.ee shared hosting allows SSH access, Python 3, custom `virtualenv` environments, and cron jobs managed through **My Zone**.

### 1. Directory Placement on Zone.ee

On Zone.ee, each domain lives under `~/domeenid/www.yourdomain.ee/` with public web files inside `htdocs/`. Place `myCron` directly beside `htdocs/` (which maps to Zone's `[[$D2ND_A]]/myCron`):

```bash
ssh virtXXXXX@yourdomain.ee
cd ~/domeenid/www.yourdomain.ee
git clone https://github.com/sergoulpus/myCron.git
cd myCron

chmod +x myCronBootstrap.sh mycron.py
cp .env.example .env
chmod 600 .env
```

### 2. Python Virtual Environments for Individual Jobs

`myCron` itself uses `/usr/bin/python3` with zero dependencies. If one of your scheduled Python scripts needs third-party packages (`requests`, `pymysql`, `pandas`, etc.), create a dedicated `virtualenv` for that script:

```bash
virtualenv --python=python3 ~/.virtualenv/myapp
~/.virtualenv/myapp/bin/pip install requests pymysql
```

Then reference that virtualenv in `config.jsonc`:

```jsonc
"my_python_task": {
    "enabled": true,
    "schedule": "*/10 * * * *",
    "python": "~/scripts/my_task.py",
    "venv": "~/.virtualenv/myapp",
    "args": ["--sync"],
    "timeout_sec": 120
}
```

### 3. Register the Single Cron Job in My Zone

1. Log in to **My Zone** (`my.zone.eu`).
2. Select your server -> **Veebimajutus** -> **Perioodilised tööd (Crontab)**.
3. Add **one** new periodic task:
   - **Interval / Cron expression**: `* * * * *` (every minute)
   - **Command**:
     ```text
     [[$D2ND_A]]/myCron/myCronBootstrap.sh
     ```
4. Save. Within 60 seconds, check `logs/bootstrap-YYYY-MM.log` and `./mycron.py list` over SSH to verify ticks are running in `< 0.2s`.

---

## Optional Discord Webhook Logging

Discord logging is **disabled by default** and completely optional. You can run:
- **No external targets** (SQLite + local `logs/` only)
- **Alert-only Discord channel** (`events: ["error", "timeout", "recovered", "skipped"]` with `throttle_repeat_errors_min: 60` so a broken 1-minute job won't spam you overnight, plus an automatic `✅ RECOVERED` message when it heals)
- **Live activity stream channel** (`events: ["ok", "error", "timeout", "recovered", "skipped"]`)
- **Both simultaneously**, or route specific jobs with `"targets": ["discord_alerts"]` (or `"targets": []` to silence a noisy job)

### Setup

1. In Discord: **Server Settings / Channel Settings -> Integrations -> Webhooks -> New Webhook -> Copy Webhook URL**.
2. Paste the URL into `.env`:
   ```dotenv
   DISCORD_ALERTS_WEBHOOK=https://discord.com/api/webhooks/...
   ```
3. In `config.jsonc`, set `"enabled": true` on `"discord_alerts"` (or `"discord_live_log"`).
4. Test immediately from SSH:
   ```bash
   ./mycron.py test-target discord_alerts
   ```

---

## Configuration Reference (`config.jsonc`)

### `settings`
| Key | Default | Description |
| --- | --- | --- |
| `timezone` | `null` | Optional IANA timezone (e.g., `"Europe/Tallinn"`) or offset (`"+02:00"`). Applied to cron schedules, CLI output, all log files (including `myCronBootstrap.sh`), and child processes. Uses server local time when `null`. |
| `default_timeout_sec` | `60` | Default timeout applied to jobs without an explicit `timeout_sec`. |
| `log_retention_days` | `90` | Days to retain `.log` files under `logs/`. |
| `history_retention_days` | `90` | Days to retain run rows in SQLite `job_runs`. |
| `max_runs_per_job` | `500` | Maximum SQLite history rows kept per job. |
| `exit_nonzero_on_error` | `false` | If `true`, `tick` prints recent worker errors on the next tick and exits `1` (triggers hosting cron email alerts). |

### `heartbeat` (Optional Dead-Man's Switch)
| Key | Default | Description |
| --- | --- | --- |
| `enabled` | `false` | Enable periodic HTTP GET pings (Healthchecks.io / Uptime Kuma Push). |
| `url` | `""` | Ping URL (supports `${HEARTBEAT_URL:-}`). |
| `interval_min` | `5` | Minimum minutes between pings. |
| `timeout_sec` | `10` | HTTP timeout for the ping request. |

### `targets.<name>` (Optional Parallel Sinks)
| Key | Default | Description |
| --- | --- | --- |
| `type` | required | `"discord"` or `"webhook"` (generic JSON POST). |
| `enabled` | `false` | Enable or disable this target. |
| `webhook_url` | required if enabled | Target endpoint URL (recommend `${ENV_VAR}`). |
| `events` | `["error","timeout","recovered","skipped"]` | Subset of `"start"`, `"ok"`, `"error"`, `"timeout"`, `"recovered"`, `"skipped"`. |
| `throttle_repeat_errors_min` | `60` | Minimum minutes between repeated failure alerts while a job remains broken (`0` disables throttling). |
| `include_output` | `true` | Include cleaned tail of stdout/response in notifications. |
| `max_output_chars` | `800` | Maximum characters of output included in notifications. |

### `jobs.<job_id>`
Every job requires `"schedule"` (standard 5-field cron, `@daily`/`@hourly`/`@weekly`/`@monthly`/`@yearly`, or 6-field with year) and **exactly one** of `"url"`, `"python"`, or `"command"`:

| Key | Description |
| --- | --- |
| `enabled` | `true` or `false` (default `true`). |
| `schedule` | Cron expression (e.g., `"*/5 * * * *"`, `"30 3 * * 1-5"`, `"@hourly"`). |
| `url` | HTTP(S) URL. Embedded `user:pass@host` is converted into an `Authorization: Basic` header automatically. |
| `method` / `headers` / `body` / `expect_status` | Optional HTTP parameters (`expect_status` defaults to `200..299`). |
| `python` | Path to `.py` file (`~` and relative paths supported). |
| `venv` | Optional virtualenv root (e.g., `"~/.virtualenv/myapp"`) or direct Python binary path. |
| `args` | Optional CLI arguments (list `["--flag", "val"]` or shell-quoted string). |
| `command` | Shell command string (`bash -c`) or argv list (`shell=False`). |
| `cwd` | Working directory (`python` jobs default to the script's folder; `command` jobs default to `myCron`'s root). |
| `env` | Extra environment variables merged into the subprocess environment. |
| `timeout_sec` | Hard timeout in seconds (kills entire process group on expiry). |
| `jitter_sec` | Random `0..N` second delay inside the background worker before running. |
| `retries` / `retry_delay_sec` | Retry failed attempts up to `retries` times, sleeping `retry_delay_sec` between attempts. |
| `expect_contains` | String or list of strings that **must** appear in the output for the run to count as `"ok"`. |
| `fail_if_contains` | String or list of strings that fail the run if found in the output (catches silent `HTTP 200` errors). |
| `targets` | Optional list of target names to override routing (`[]` disables external notifications for that job). |

---

## CLI Reference

```bash
./mycron.py tick                          # Run scheduler tick (default; invoked by myCronBootstrap.sh)
./mycron.py list                          # Show all jobs, types, schedules, last status, locks, and next run
./mycron.py run <job_id> [--notify]       # Run one job interactively in foreground (even if disabled)
./mycron.py history [job_id] [-n 20]      # Show recent run history from SQLite
./mycron.py logs <job_id> [-n 50]         # Tail the latest output log for a job (alias: log)
./mycron.py test-target [target_name]     # Send a test embed/payload to Discord or webhook targets
./mycron.py validate                      # Validate config.jsonc, .env vars, cron schedules, and paths
```

---

## Adding Custom Notification Targets

`myCron` uses a simple plugin registry in `mycron/sinks/__init__.py`. To add a new target (e.g., Telegram, Slack, ntfy):

1. Create `mycron/sinks/my_target.py` subclassing `BaseSink` and implementing `send(self, event: JobEvent) -> None`.
2. Register `"my_target": MyTargetSink` in `SINK_TYPES` inside `mycron/sinks/__init__.py` and add `"my_target"` to `VALID_TARGET_TYPES` in `mycron/config.py`.

---

## License

[MIT](LICENSE)
