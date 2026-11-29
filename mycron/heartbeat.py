"""Optional Dead-Man's Switch heartbeat ping (e.g. Healthchecks.io / Uptime Kuma)."""

from __future__ import annotations

import time
import urllib.request
from typing import Callable

from .config import HeartbeatConfig
from .store import StateStore


def maybe_send_heartbeat(
    hb: HeartbeatConfig,
    store: StateStore,
    log_fn: Callable[[str], None],
    *,
    now_ts: float | None = None,
) -> bool:
    """Ping configured heartbeat URL if interval_min has elapsed. Returns True if sent."""
    if not hb.enabled or not hb.url:
        return False

    now = now_ts if now_ts is not None else time.time()
    last_raw = store.get_meta("last_heartbeat_at")
    if last_raw is not None:
        try:
            last_ts = float(last_raw)
            # 5s tolerance avoids drifting a 5-min heartbeat onto 6-min boundaries
            if (now - last_ts) < (hb.interval_min * 60 - 5):
                return False
        except ValueError:
            pass

    req = urllib.request.Request(
        hb.url,
        headers={"User-Agent": "myCron/2.0"},
        method="GET",
    )
    try:
        with urllib.request.urlopen(req, timeout=hb.timeout_sec) as resp:
            _ = resp.read(256)
        store.set_meta("last_heartbeat_at", str(now))
        return True
    except Exception as exc:
        log_fn(f"Heartbeat ping failed ({hb.url}): {exc}")
        return False
