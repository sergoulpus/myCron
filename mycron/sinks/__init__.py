"""Sink registry, event routing, throttling, and parallel delivery dispatcher."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Dict, List, Optional, Tuple, Type

from ..config import AppConfig, JobConfig, TargetConfig
from ..store import StateStore
from .base import BaseSink, JobEvent
from .discord import DiscordWebhookSink
from .file_sink import LocalFileSink
from .webhook import GenericWebhookSink

SINK_TYPES: Dict[str, Type[BaseSink]] = {
    "discord": DiscordWebhookSink,  # type: ignore[type-abstract]
    "webhook": GenericWebhookSink,  # type: ignore[type-abstract]
}


def build_sink(target: TargetConfig) -> BaseSink:
    cls = SINK_TYPES.get(target.type)
    if cls is None:
        raise ValueError(f"Unknown sink type: {target.type}")
    return cls(target)  # type: ignore[call-arg]


class SinkDispatcher:
    """Routes events to local file logging and fans out external sinks in parallel."""

    def __init__(
        self,
        config: AppConfig,
        file_sink: LocalFileSink,
        store: Optional[StateStore] = None,
    ) -> None:
        self.config = config
        self.file_sink = file_sink
        self.store = store

    def any_target_wants(
        self, event_type: str, job: Optional[JobConfig] = None
    ) -> bool:
        for t_name, target in self.config.targets.items():
            if not target.enabled:
                continue
            if job is not None and job.targets is not None and t_name not in job.targets:
                continue
            if event_type in target.events:
                return True
        return False

    def _select_event_for_target(
        self,
        event: JobEvent,
        target: TargetConfig,
        *,
        was_failing: bool,
    ) -> Optional[JobEvent]:
        """Resolve which event (including ok vs recovered) a target should receive."""
        if event.event_type == "test":
            return event

        if event.event_type == "ok" and was_failing:
            if "recovered" in target.events:
                return JobEvent(
                    event_type="recovered",
                    job_id=event.job_id,
                    job_type=event.job_type,
                    schedule=event.schedule,
                    trigger=event.trigger,
                    started_at=event.started_at,
                    finished_at=event.finished_at,
                    duration_ms=event.duration_ms,
                    attempts=event.attempts,
                    max_attempts=event.max_attempts,
                    exit_code=event.exit_code,
                    error_message=event.error_message,
                    output=event.output,
                    consecutive_failures=0,
                    prior_failures=event.prior_failures,
                    hostname=event.hostname,
                )
            if "ok" in target.events:
                return event
            return None

        if event.event_type not in target.events:
            return None

        if (
            event.event_type in ("error", "timeout")
            and self.store is not None
            and target.throttle_repeat_errors_min > 0
            and event.consecutive_failures > 1
        ):
            if self.store.should_throttle_target(
                event.job_id, target.name, target.throttle_repeat_errors_min
            ):
                self.file_sink.write_scheduler_line(
                    "DEBUG",
                    f"Throttled repeat {event.event_type} alert to target={target.name} "
                    f"for job={event.job_id} (streak={event.consecutive_failures})",
                )
                return None

        return event

    def dispatch(
        self,
        event: JobEvent,
        job: Optional[JobConfig] = None,
        *,
        was_failing: bool = False,
        include_external: bool = True,
    ) -> None:
        """Write to LocalFileSink and send matching external sinks concurrently."""
        self.file_sink.send(event)

        if not include_external or not self.config.targets:
            return

        deliveries: List[Tuple[TargetConfig, BaseSink, JobEvent]] = []
        for t_name, target in self.config.targets.items():
            if not target.enabled:
                continue
            if job is not None and job.targets is not None and t_name not in job.targets:
                continue
            routed_event = self._select_event_for_target(
                event, target, was_failing=was_failing
            )
            if routed_event is None:
                continue
            deliveries.append((target, build_sink(target), routed_event))

        if not deliveries:
            return

        with ThreadPoolExecutor(max_workers=min(8, len(deliveries))) as pool:
            futures = {
                pool.submit(sink.send, routed): (target, routed)
                for target, sink, routed in deliveries
            }
            for fut in as_completed(futures):
                target, routed = futures[fut]
                try:
                    fut.result()
                    if (
                        self.store is not None
                        and routed.event_type in ("error", "timeout")
                    ):
                        self.store.mark_target_alerted(routed.job_id, target.name)
                except Exception as exc:
                    self.file_sink.write_scheduler_line(
                        "ERROR",
                        f"Target '{target.name}' delivery failed for job '{routed.job_id}': {exc}",
                    )
