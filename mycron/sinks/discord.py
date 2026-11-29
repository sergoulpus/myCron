"""Discord Webhook sink formatting job events into rich color-coded embeds."""

from __future__ import annotations

import json
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from typing import Any, Dict, List

from ..config import TargetConfig
from .base import BaseSink, JobEvent, clean_output_snippet

_COLORS: Dict[str, int] = {
    "ok": 0x2ECC71,
    "recovered": 0x2ECC71,
    "error": 0xE74C3C,
    "timeout": 0xE67E22,
    "skipped": 0xF1C40F,
    "start": 0x3498DB,
    "test": 0x3498DB,
}

_TITLES: Dict[str, str] = {
    "ok": "✅ OK",
    "recovered": "✅ RECOVERED",
    "error": "❌ ERROR",
    "timeout": "⏱️ TIMEOUT",
    "skipped": "⚠️ SKIPPED (Overlap Locked)",
    "start": "▶️ STARTED",
    "test": "🔔 TEST NOTIFICATION",
}


class DiscordWebhookSink(BaseSink):
    """Sends structured Discord embeds via webhook URL with 429 retry support."""

    def __init__(self, target: TargetConfig) -> None:
        super().__init__(target.name)
        self.target = target

    def _build_payload(self, event: JobEvent) -> Dict[str, Any]:
        prefix = _TITLES.get(event.event_type, event.event_type.upper())
        title = f"{prefix}: {event.job_id}"[:256]
        color = _COLORS.get(event.event_type, 0x95A5A6)

        fields: List[Dict[str, Any]] = [
            {"name": "Type", "value": f"`{event.job_type}`", "inline": True},
            {"name": "Schedule", "value": f"`{event.schedule}`", "inline": True},
            {"name": "Duration", "value": f"`{event.duration_ms} ms`", "inline": True},
        ]
        if event.exit_code is not None:
            code_label = "HTTP Status" if event.job_type == "url" else "Exit Code"
            fields.append(
                {"name": code_label, "value": f"`{event.exit_code}`", "inline": True}
            )
        if event.max_attempts > 1 or event.attempts > 1:
            fields.append(
                {
                    "name": "Attempts",
                    "value": f"`{event.attempts}/{event.max_attempts}`",
                    "inline": True,
                }
            )
        if event.event_type == "recovered" and event.prior_failures > 0:
            fields.append(
                {
                    "name": "Recovered After",
                    "value": f"`{event.prior_failures} failure(s)`",
                    "inline": True,
                }
            )
        elif event.consecutive_failures > 1:
            fields.append(
                {
                    "name": "Failure Streak",
                    "value": f"`{event.consecutive_failures}`",
                    "inline": True,
                }
            )
        if event.hostname:
            fields.append(
                {"name": "Host", "value": f"`{event.hostname}`", "inline": True}
            )

        desc_parts: List[str] = []
        if event.error_message:
            desc_parts.append(f"**Reason:** {event.error_message}")

        if self.target.include_output and event.output:
            snippet = clean_output_snippet(event.output, self.target.max_output_chars)
            if snippet:
                desc_parts.append(f"```text\n{snippet}\n```")

        description = "\n\n".join(desc_parts)
        if len(description) > 4000:
            description = description[:3980] + "\n... [truncated]\n```"

        ts_iso = datetime.fromtimestamp(
            event.finished_at or time.time(), tz=timezone.utc
        ).isoformat()

        embed: Dict[str, Any] = {
            "title": title,
            "color": color,
            "fields": fields[:25],
            "timestamp": ts_iso,
            "footer": {"text": f"myCron • trigger={event.trigger}"},
        }
        if description:
            embed["description"] = description

        payload: Dict[str, Any] = {
            "username": self.target.username or "myCron",
            "embeds": [embed],
        }
        if self.target.avatar_url:
            payload["avatar_url"] = self.target.avatar_url
        return payload

    def send(self, event: JobEvent) -> None:
        if not self.target.webhook_url:
            raise RuntimeError(f"Discord target '{self.name}' has no webhook_url")

        body = json.dumps(self._build_payload(event)).encode("utf-8")
        headers = {
            "Content-Type": "application/json",
            "User-Agent": "myCron/2.0",
        }
        headers.update(self.target.headers)

        for attempt in range(2):
            req = urllib.request.Request(
                self.target.webhook_url,
                data=body,
                headers=headers,
                method="POST",
            )
            try:
                with urllib.request.urlopen(req, timeout=self.target.timeout_sec) as resp:
                    _ = resp.read(256)
                return
            except urllib.error.HTTPError as exc:
                err_body = ""
                try:
                    err_body = exc.read().decode("utf-8", errors="replace")
                except Exception:
                    pass
                retry_after = exc.headers.get("Retry-After") if exc.headers else None
                exc.close()
                if exc.code == 429 and attempt == 0:
                    delay = 1.0
                    if retry_after:
                        try:
                            delay = min(5.0, max(0.2, float(retry_after)))
                        except ValueError:
                            delay = 1.0
                    time.sleep(delay)
                    continue
                raise RuntimeError(
                    f"Discord webhook HTTP {exc.code}: {err_body[:200]}"
                ) from exc
