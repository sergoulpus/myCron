"""Generic JSON POST webhook sink (reference implementation for custom targets)."""

from __future__ import annotations

import json
import urllib.request
from dataclasses import asdict

from ..config import TargetConfig
from .base import BaseSink, JobEvent, clean_output_snippet


class GenericWebhookSink(BaseSink):
    """Posts JobEvent payloads as JSON to an arbitrary HTTP(S) endpoint."""

    def __init__(self, target: TargetConfig) -> None:
        super().__init__(target.name)
        self.target = target

    def send(self, event: JobEvent) -> None:
        if not self.target.webhook_url:
            raise RuntimeError(f"Webhook target '{self.name}' has no webhook_url")

        payload = asdict(event)
        if self.target.include_output and event.output:
            payload["output"] = clean_output_snippet(
                event.output, self.target.max_output_chars
            )
        else:
            payload["output"] = ""

        headers = {
            "Content-Type": "application/json",
            "User-Agent": "myCron/2.0",
        }
        headers.update(self.target.headers)

        req = urllib.request.Request(
            self.target.webhook_url,
            data=json.dumps(payload).encode("utf-8"),
            headers=headers,
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=self.target.timeout_sec) as resp:
            _ = resp.read(256)
