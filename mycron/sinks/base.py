"""Base event model, HTML-to-text sanitization, and sink interface."""

from __future__ import annotations

import html
import re
from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import Optional

_BLOCK_TAG_RE = re.compile(r"</?(?:div|p|br|tr|li|h[1-6])\b[^>]*>", re.IGNORECASE)
_ANY_TAG_RE = re.compile(r"<[^>]+>")
_MULTI_NEWLINE_RE = re.compile(r"\n{3,}")


@dataclass
class JobEvent:
    event_type: str  # "start" | "ok" | "error" | "timeout" | "recovered" | "skipped" | "test"
    job_id: str
    job_type: str  # "url" | "python" | "command" | "system"
    schedule: str
    trigger: str  # "cron" | "manual" | "test"
    started_at: float
    finished_at: float
    duration_ms: int
    attempts: int
    max_attempts: int
    exit_code: Optional[int]
    error_message: str
    output: str
    consecutive_failures: int = 0
    prior_failures: int = 0
    hostname: str = ""


def clean_output_snippet(text: str, max_chars: int) -> str:
    """Convert HTML-ish job output to readable plain text and return trailing snippet."""
    if not text:
        return ""

    cleaned = text
    if "<" in cleaned and ">" in cleaned:
        cleaned = _BLOCK_TAG_RE.sub("\n", cleaned)
        cleaned = _ANY_TAG_RE.sub("", cleaned)
        cleaned = html.unescape(cleaned)

    cleaned = cleaned.replace("\r\n", "\n").replace("\r", "\n")
    lines = [line.rstrip() for line in cleaned.splitlines()]
    cleaned = "\n".join(lines).strip()
    cleaned = _MULTI_NEWLINE_RE.sub("\n\n", cleaned)
    cleaned = cleaned.replace("```", "` ` `")

    if max_chars > 0 and len(cleaned) > max_chars:
        tail = cleaned[-(max_chars - 18) :] if max_chars > 18 else cleaned[-max_chars:]
        return f"... [truncated]\n{tail}"
    return cleaned


class BaseSink(ABC):
    """Abstract base class for logging/notification sinks."""

    def __init__(self, name: str) -> None:
        self.name = name

    @abstractmethod
    def send(self, event: JobEvent) -> None:
        """Deliver a JobEvent to this target."""
