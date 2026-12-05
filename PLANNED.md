# Planned Features & Roadmap

Ideas and enhancements tracked for future versions of `myCron` while preserving its core principle: **zero mandatory external `pip` dependencies and single-cron shared-hosting compatibility**.

---

## Configuration & Deployment (Next Up)

- [x] **Separate Jobs & Settings Config Files**: Split job definitions (`jobs.jsonc` / `jobs.d/*.jsonc`) from core scheduler, heartbeat, and notification target settings (`config.jsonc`), with gitignored local/server configs (`config.local.jsonc` / `jobs.jsonc`) so `git pull` updates never conflict with live server jobs.

## Notification & Logging Sinks (`mycron/sinks/`)

- [ ] **Telegram Bot Sink** (`type: "telegram"`): Send formatted Markdown/HTML summaries via `api.telegram.org/bot<token>/sendMessage`.
- [ ] **ntfy.sh / Gotify Sink** (`type: "ntfy"` / `"gotify"`): Lightweight push notifications with priority mapping (`ok` -> low, `error`/`timeout` -> high).
- [ ] **Slack Incoming Webhook Sink** (`type: "slack"`): Block Kit formatting parallel to the Discord sink.
- [ ] **SMTP Email Sink** (`type: "email"`): Built-in Python `smtplib` alerts for environments without webhook access.
- [ ] **Discord Log File Attachments**: Automatically attach full `.txt` output as a multipart file upload when job output exceeds `max_output_chars`.

## Scheduling & Execution

- [ ] **Job Chaining / Dependencies (`after`)**: Trigger follow-up jobs automatically after a parent job finishes (`on_success`, `on_always`).
- [ ] **Catch-Up / Missed-Run Policies**: Configurable `"misfire_policy": "skip" | "run_once"` if the host server was offline across a scheduled window.
- [ ] **Concurrency Caps (`max_concurrent_jobs`)**: Optional global semaphore/limit for low-RAM shared hosting plans when many jobs share `*/5` or `@hourly`.
- [ ] **Runtime Override Flags**: Per-job `allow_overlap: true` option for rare stateless jobs that intentionally allow parallel instances.

## CLI & Observability

- [ ] **Static HTML Status Dashboard (`mycron.py dashboard`)**: Generate a self-contained single-file HTML report (status badges, 24h success rate, duration sparks) from SQLite history.
- [ ] **Per-Job Stats Command (`mycron.py stats [job_id]`)**: Print p50/p95 duration, uptime percentage, and failure counts over the last 7/30 days.
- [ ] **Quiet Hours / Maintenance Windows**: Suppress non-critical notifications during scheduled host maintenance windows.
