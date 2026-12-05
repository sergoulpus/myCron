"""Configuration loading, string-safe JSONC stripping, .env interpolation, and validation."""

from __future__ import annotations

import json
import os
import re
from dataclasses import dataclass, field
from datetime import timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional, Set, Tuple, Union

from .schedule import CronSchedule

try:
    from zoneinfo import ZoneInfo
except ImportError:  # Python 3.8 fallback
    ZoneInfo = None  # type: ignore[misc, assignment]

VALID_EVENTS = frozenset({"start", "ok", "error", "timeout", "recovered", "skipped"})
VALID_TARGET_TYPES = frozenset({"discord", "webhook"})
SAFE_ID_RE = re.compile(r"^[A-Za-z0-9_.-]+$")
_COMMENT_RE = re.compile(r'("(?:\\.|[^"\\])*")|//[^\r\n]*|/\*[\s\S]*?\*/')
_TRAILING_COMMA_RE = re.compile(r'("(?:\\.|[^"\\])*")|,\s*([}\]])')
_ENV_VAR_RE = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)(?::-(.*?))?\}")


class ConfigError(Exception):
    """Raised when configuration loading or validation fails."""


def load_dotenv(env_path: Path) -> Dict[str, str]:
    """Parse a .env file and merge with os.environ (process env takes precedence)."""
    file_vars: Dict[str, str] = {}
    if env_path.is_file():
        text = env_path.read_text(encoding="utf-8")
        for lineno, raw_line in enumerate(text.splitlines(), start=1):
            line = raw_line.strip()
            if not line or line.startswith("#"):
                continue
            if line.startswith("export "):
                line = line[7:].strip()
            if "=" not in line:
                raise ConfigError(f"Invalid .env syntax at {env_path}:{lineno}")
            key, value = line.split("=", 1)
            key = key.strip()
            value = value.strip()
            if (
                len(value) >= 2
                and value[0] == value[-1]
                and value[0] in ("'", '"')
            ):
                value = value[1:-1]
            if not key:
                raise ConfigError(f"Empty key in {env_path}:{lineno}")
            file_vars[key] = value

    merged = dict(file_vars)
    merged.update(os.environ)
    return merged


def strip_jsonc(text: str) -> str:
    """Remove // and /* */ comments and trailing commas while preserving strings."""
    no_comments = _COMMENT_RE.sub(lambda m: m.group(1) or "", text)
    return _TRAILING_COMMA_RE.sub(
        lambda m: m.group(1) if m.group(1) is not None else m.group(2),
        no_comments,
    )


def _interpolate_str(
    value: str, env_map: Mapping[str, str], strict: bool, path_desc: str
) -> Tuple[str, List[str]]:
    missing: List[str] = []

    def _replace(match: re.Match[str]) -> str:
        var_name = match.group(1)
        default_val = match.group(2)
        if var_name in env_map and env_map[var_name] != "":
            return env_map[var_name]
        if default_val is not None:
            return default_val
        missing.append(var_name)
        if strict:
            raise ConfigError(
                f"Missing required environment variable '${{{var_name}}}' in {path_desc}"
            )
        return ""

    return _ENV_VAR_RE.sub(_replace, value), missing


def _interpolate_value(
    value: Any, env_map: Mapping[str, str], strict: bool, path_desc: str
) -> Tuple[Any, List[str]]:
    if isinstance(value, str):
        return _interpolate_str(value, env_map, strict, path_desc)
    if isinstance(value, list):
        out_list = []
        missing_all: List[str] = []
        for idx, item in enumerate(value):
            val, missing = _interpolate_value(
                item, env_map, strict, f"{path_desc}[{idx}]"
            )
            out_list.append(val)
            missing_all.extend(missing)
        return out_list, missing_all
    if isinstance(value, dict):
        out_dict: Dict[str, Any] = {}
        missing_all = []
        for k, v in value.items():
            val, missing = _interpolate_value(
                v, env_map, strict, f"{path_desc}.{k}"
            )
            out_dict[k] = val
            missing_all.extend(missing)
        return out_dict, missing_all
    return value, []


def _as_str_list(value: Any, field_name: str, job_id: str) -> List[str]:
    if value is None:
        return []
    if isinstance(value, str):
        return [value]
    if isinstance(value, list) and all(isinstance(x, str) for x in value):
        return list(value)
    raise ConfigError(f"Job '{job_id}': '{field_name}' must be a string or list of strings")


@dataclass
class SettingsConfig:
    timezone: Optional[str] = None
    default_timeout_sec: int = 60
    log_retention_days: int = 90
    history_retention_days: int = 90
    max_runs_per_job: int = 500
    exit_nonzero_on_error: bool = False

    def get_tzinfo(self) -> Optional[Any]:
        if not self.timezone:
            return None
        tz_str = self.timezone.strip()
        if tz_str.upper() == "UTC":
            return timezone.utc
        offset_match = re.match(r"^([+-])(\d{2}):?(\d{2})$", tz_str)
        if offset_match:
            sign = 1 if offset_match.group(1) == "+" else -1
            hours = int(offset_match.group(2))
            minutes = int(offset_match.group(3))
            if hours > 23 or minutes > 59:
                raise ConfigError(f"Invalid timezone offset '{self.timezone}'")
            return timezone(sign * timedelta(hours=hours, minutes=minutes))
        if ZoneInfo is None:
            raise ConfigError(
                "Configured 'settings.timezone' requires Python 3.9+ zoneinfo module"
            )
        try:
            return ZoneInfo(tz_str)
        except Exception as exc:
            raise ConfigError(f"Invalid timezone '{self.timezone}': {exc}") from exc


@dataclass
class HeartbeatConfig:
    enabled: bool = False
    url: str = ""
    interval_min: int = 5
    timeout_sec: int = 10


@dataclass
class TargetConfig:
    name: str
    type: str
    enabled: bool = False
    events: Set[str] = field(
        default_factory=lambda: {"error", "timeout", "recovered", "skipped"}
    )
    throttle_repeat_errors_min: int = 60
    include_output: bool = True
    max_output_chars: int = 800
    timeout_sec: int = 10
    webhook_url: str = ""
    username: str = "myCron"
    avatar_url: str = ""
    headers: Dict[str, str] = field(default_factory=dict)


@dataclass
class JobConfig:
    id: str
    schedule: str
    cron: CronSchedule
    enabled: bool = True
    description: str = ""
    # Action type: exactly one of url / python / command
    url: Optional[str] = None
    method: str = "GET"
    headers: Dict[str, str] = field(default_factory=dict)
    body: Optional[str] = None
    expect_status: Optional[List[int]] = None
    python: Optional[str] = None
    venv: Optional[str] = None
    args: Union[List[str], str] = field(default_factory=list)
    command: Optional[Union[str, List[str]]] = None
    cwd: Optional[str] = None
    env: Dict[str, str] = field(default_factory=dict)
    timeout_sec: int = 60
    jitter_sec: int = 0
    retries: int = 0
    retry_delay_sec: float = 5.0
    expect_contains: List[str] = field(default_factory=list)
    fail_if_contains: List[str] = field(default_factory=list)
    targets: Optional[List[str]] = None

    @property
    def job_type(self) -> str:
        if self.url is not None:
            return "url"
        if self.python is not None:
            return "python"
        return "command"


@dataclass
class AppConfig:
    base_dir: Path
    config_path: Path
    settings: SettingsConfig
    heartbeat: HeartbeatConfig
    targets: Dict[str, TargetConfig]
    jobs: Dict[str, JobConfig]
    env_map: Dict[str, str]
    loaded_files: List[Path] = field(default_factory=list)


def _deep_merge(base: Dict[str, Any], override: Dict[str, Any]) -> Dict[str, Any]:
    """Recursively merge override dict onto base dict (returns new dict)."""
    merged: Dict[str, Any] = dict(base)
    for key, val in override.items():
        if key in merged and isinstance(merged[key], dict) and isinstance(val, dict):
            merged[key] = _deep_merge(merged[key], val)
        else:
            merged[key] = val
    return merged


def _read_jsonc_object(path: Path) -> Dict[str, Any]:
    raw_text = path.read_text(encoding="utf-8")
    try:
        data = json.loads(strip_jsonc(raw_text))
    except json.JSONDecodeError as exc:
        raise ConfigError(f"Invalid JSONC in {path}: {exc}") from exc
    if not isinstance(data, dict):
        raise ConfigError(f"Top-level content in {path} must be a JSON object")
    return data


def _extract_jobs_map(data: Dict[str, Any], source: Path) -> Dict[str, Any]:
    """Support both {'jobs': {...}} wrapper and direct {job_id: {...}} format."""
    if "jobs" in data:
        jobs_obj = data["jobs"]
        if jobs_obj is None:
            return {}
        if not isinstance(jobs_obj, dict):
            raise ConfigError(f"'jobs' in {source} must be an object")
        return dict(jobs_obj)
    return dict(data)


def load_config(
    config_path: Path, env_path: Optional[Path] = None
) -> Tuple[AppConfig, List[str]]:
    """Load, merge, interpolate, and validate config.jsonc (+ local/jobs files) and .env."""
    resolved_config = config_path.resolve()
    base_dir = resolved_config.parent
    if env_path is None:
        env_path = base_dir / ".env"

    if not resolved_config.is_file():
        raise ConfigError(f"Config file not found: {resolved_config}")

    env_map = load_dotenv(env_path)
    loaded_files: List[Path] = [resolved_config]
    raw_data = _read_jsonc_object(resolved_config)

    # Optional local settings/targets/heartbeat override (config.local.jsonc)
    local_override = resolved_config.with_name("config.local.jsonc")
    if local_override != resolved_config and local_override.is_file():
        raw_data = _deep_merge(raw_data, _read_jsonc_object(local_override))
        loaded_files.append(local_override)

    warnings: List[str] = []

    # Settings
    raw_settings, _ = _interpolate_value(
        raw_data.get("settings", {}), env_map, strict=True, path_desc="settings"
    )
    if not isinstance(raw_settings, dict):
        raise ConfigError("'settings' must be an object")
    settings = SettingsConfig(
        timezone=raw_settings.get("timezone"),
        default_timeout_sec=int(raw_settings.get("default_timeout_sec", 60)),
        log_retention_days=int(raw_settings.get("log_retention_days", 90)),
        history_retention_days=int(raw_settings.get("history_retention_days", 90)),
        max_runs_per_job=int(raw_settings.get("max_runs_per_job", 500)),
        exit_nonzero_on_error=bool(raw_settings.get("exit_nonzero_on_error", False)),
    )
    if settings.default_timeout_sec <= 0:
        raise ConfigError("'settings.default_timeout_sec' must be > 0")
    settings.get_tzinfo()

    # Heartbeat (optional)
    raw_hb = raw_data.get("heartbeat", {}) or {}
    if not isinstance(raw_hb, dict):
        raise ConfigError("'heartbeat' must be an object")
    hb_enabled = bool(raw_hb.get("enabled", False))
    hb_interp, hb_missing = _interpolate_value(
        raw_hb, env_map, strict=hb_enabled, path_desc="heartbeat"
    )
    if hb_missing:
        warnings.append(
            f"Disabled heartbeat references unset env vars: {', '.join(hb_missing)}"
        )
    heartbeat = HeartbeatConfig(
        enabled=hb_enabled,
        url=str(hb_interp.get("url", "")).strip(),
        interval_min=int(hb_interp.get("interval_min", 5)),
        timeout_sec=int(hb_interp.get("timeout_sec", 10)),
    )
    if heartbeat.enabled and not heartbeat.url:
        raise ConfigError("Enabled 'heartbeat' requires a non-empty 'url'")
    if heartbeat.interval_min <= 0:
        raise ConfigError("'heartbeat.interval_min' must be > 0")

    # Targets (optional)
    raw_targets = raw_data.get("targets", {}) or {}
    if not isinstance(raw_targets, dict):
        raise ConfigError("'targets' must be an object")
    targets: Dict[str, TargetConfig] = {}
    for t_name, t_raw in raw_targets.items():
        if not SAFE_ID_RE.match(t_name):
            raise ConfigError(
                f"Target name '{t_name}' must match [A-Za-z0-9_.-]+"
            )
        if not isinstance(t_raw, dict):
            raise ConfigError(f"Target '{t_name}' must be an object")
        t_enabled = bool(t_raw.get("enabled", False))
        t_interp, t_missing = _interpolate_value(
            t_raw, env_map, strict=t_enabled, path_desc=f"targets.{t_name}"
        )
        if t_missing:
            warnings.append(
                f"Disabled target '{t_name}' references unset env vars: {', '.join(t_missing)}"
            )
        t_type = str(t_interp.get("type", "")).strip().lower()
        if t_type not in VALID_TARGET_TYPES:
            raise ConfigError(
                f"Target '{t_name}': unsupported type '{t_type}' (expected one of {sorted(VALID_TARGET_TYPES)})"
            )
        events_list = t_interp.get("events", ["error", "timeout", "recovered", "skipped"])
        if not isinstance(events_list, list):
            raise ConfigError(f"Target '{t_name}': 'events' must be a list")
        events_set = {str(e).strip().lower() for e in events_list}
        invalid_ev = events_set - VALID_EVENTS
        if invalid_ev:
            raise ConfigError(
                f"Target '{t_name}': invalid events {sorted(invalid_ev)}"
            )
        webhook_url = str(
            t_interp.get("webhook_url", t_interp.get("url", ""))
        ).strip()
        if t_enabled and not webhook_url:
            raise ConfigError(
                f"Enabled target '{t_name}' requires a non-empty 'webhook_url'"
            )
        headers_raw = t_interp.get("headers", {}) or {}
        if not isinstance(headers_raw, dict):
            raise ConfigError(f"Target '{t_name}': 'headers' must be an object")

        targets[t_name] = TargetConfig(
            name=t_name,
            type=t_type,
            enabled=t_enabled,
            events=events_set,
            throttle_repeat_errors_min=int(
                t_interp.get("throttle_repeat_errors_min", 60)
            ),
            include_output=bool(t_interp.get("include_output", True)),
            max_output_chars=int(t_interp.get("max_output_chars", 800)),
            timeout_sec=int(t_interp.get("timeout_sec", 10)),
            webhook_url=webhook_url,
            username=str(t_interp.get("username", "myCron")),
            avatar_url=str(t_interp.get("avatar_url", "")),
            headers={str(k): str(v) for k, v in headers_raw.items()},
        )

    # Jobs: start with inline "jobs" in config.jsonc / config.local.jsonc (if any),
    # then load jobs.jsonc and jobs.d/*.jsonc (or custom jobs_file / jobs_dir).
    raw_jobs_inline = raw_data.get("jobs", {}) or {}
    if not isinstance(raw_jobs_inline, dict):
        raise ConfigError("'jobs' must be an object")
    raw_jobs: Dict[str, Any] = dict(raw_jobs_inline)

    jobs_file_cfg = raw_data.get("jobs_file", "jobs.jsonc")
    if jobs_file_cfg:
        jobs_file_path = Path(str(jobs_file_cfg))
        if not jobs_file_path.is_absolute():
            jobs_file_path = base_dir / jobs_file_path
        if jobs_file_path.is_file():
            loaded_files.append(jobs_file_path)
            for jid, jdef in _extract_jobs_map(
                _read_jsonc_object(jobs_file_path), jobs_file_path
            ).items():
                if jid in raw_jobs:
                    raise ConfigError(
                        f"Duplicate job ID '{jid}' in {jobs_file_path}"
                    )
                raw_jobs[jid] = jdef

    jobs_dir_cfg = raw_data.get("jobs_dir", "jobs.d")
    if jobs_dir_cfg:
        jobs_dir_path = Path(str(jobs_dir_cfg))
        if not jobs_dir_path.is_absolute():
            jobs_dir_path = base_dir / jobs_dir_path
        if jobs_dir_path.is_dir():
            for jf in sorted(
                p
                for p in jobs_dir_path.iterdir()
                if p.is_file() and p.suffix in (".jsonc", ".json")
            ):
                loaded_files.append(jf)
                for jid, jdef in _extract_jobs_map(
                    _read_jsonc_object(jf), jf
                ).items():
                    if jid in raw_jobs:
                        raise ConfigError(f"Duplicate job ID '{jid}' in {jf}")
                    raw_jobs[jid] = jdef

    jobs: Dict[str, JobConfig] = {}
    for job_id, j_raw in raw_jobs.items():
        if not SAFE_ID_RE.match(job_id):
            raise ConfigError(
                f"Job ID '{job_id}' must match [A-Za-z0-9_.-]+"
            )
        if not isinstance(j_raw, dict):
            raise ConfigError(f"Job '{job_id}' must be an object")
        j_enabled = bool(j_raw.get("enabled", True))
        j_interp, j_missing = _interpolate_value(
            j_raw, env_map, strict=j_enabled, path_desc=f"jobs.{job_id}"
        )
        if j_missing:
            warnings.append(
                f"Disabled job '{job_id}' references unset env vars: {', '.join(j_missing)}"
            )

        schedule_str = str(j_interp.get("schedule", "")).strip()
        if not schedule_str:
            raise ConfigError(f"Job '{job_id}' requires 'schedule'")
        try:
            cron = CronSchedule(schedule_str)
        except ValueError as exc:
            raise ConfigError(f"Job '{job_id}' invalid schedule '{schedule_str}': {exc}") from exc

        action_keys = [k for k in ("url", "python", "command") if j_interp.get(k) is not None]
        if len(action_keys) != 1:
            raise ConfigError(
                f"Job '{job_id}' must define exactly one of 'url', 'python', or 'command' (found {action_keys})"
            )

        j_targets_raw = j_interp.get("targets")
        j_targets: Optional[List[str]] = None
        if j_targets_raw is not None:
            if not isinstance(j_targets_raw, list) or not all(
                isinstance(x, str) for x in j_targets_raw
            ):
                raise ConfigError(f"Job '{job_id}': 'targets' must be a list of target names")
            j_targets = list(j_targets_raw)
            for t_ref in j_targets:
                if t_ref not in targets:
                    warnings.append(
                        f"Job '{job_id}' references unknown target '{t_ref}'"
                    )

        headers_obj = j_interp.get("headers", {}) or {}
        env_obj = j_interp.get("env", {}) or {}
        if not isinstance(headers_obj, dict) or not isinstance(env_obj, dict):
            raise ConfigError(f"Job '{job_id}': 'headers' and 'env' must be objects")

        expect_status_raw = j_interp.get("expect_status")
        expect_status: Optional[List[int]] = None
        if expect_status_raw is not None:
            if isinstance(expect_status_raw, int):
                expect_status = [expect_status_raw]
            elif isinstance(expect_status_raw, list) and all(
                isinstance(x, int) for x in expect_status_raw
            ):
                expect_status = list(expect_status_raw)
            else:
                raise ConfigError(
                    f"Job '{job_id}': 'expect_status' must be an int or list of ints"
                )

        args_raw = j_interp.get("args", [])
        if not isinstance(args_raw, (list, str)):
            raise ConfigError(f"Job '{job_id}': 'args' must be a list or string")

        cmd_raw = j_interp.get("command")
        if cmd_raw is not None and not isinstance(cmd_raw, (str, list)):
            raise ConfigError(f"Job '{job_id}': 'command' must be a string or list")

        timeout_sec = int(j_interp.get("timeout_sec", settings.default_timeout_sec))
        jitter_sec = int(j_interp.get("jitter_sec", 0))
        retries = int(j_interp.get("retries", 0))
        retry_delay_sec = float(j_interp.get("retry_delay_sec", 5.0))
        if timeout_sec <= 0:
            raise ConfigError(f"Job '{job_id}': 'timeout_sec' must be > 0")
        if jitter_sec < 0 or retries < 0 or retry_delay_sec < 0:
            raise ConfigError(
                f"Job '{job_id}': jitter_sec, retries, and retry_delay_sec must be >= 0"
            )

        jobs[job_id] = JobConfig(
            id=job_id,
            schedule=schedule_str,
            cron=cron,
            enabled=j_enabled,
            description=str(j_interp.get("description", "")),
            url=str(j_interp["url"]).strip() if "url" in action_keys else None,
            method=str(j_interp.get("method", "GET")).upper(),
            headers={str(k): str(v) for k, v in headers_obj.items()},
            body=str(j_interp["body"]) if j_interp.get("body") is not None else None,
            expect_status=expect_status,
            python=str(j_interp["python"]).strip() if "python" in action_keys else None,
            venv=str(j_interp["venv"]).strip() if j_interp.get("venv") else None,
            args=args_raw,
            command=cmd_raw if "command" in action_keys else None,
            cwd=str(j_interp["cwd"]).strip() if j_interp.get("cwd") else None,
            env={str(k): str(v) for k, v in env_obj.items()},
            timeout_sec=timeout_sec,
            jitter_sec=jitter_sec,
            retries=retries,
            retry_delay_sec=retry_delay_sec,
            expect_contains=_as_str_list(
                j_interp.get("expect_contains"), "expect_contains", job_id
            ),
            fail_if_contains=_as_str_list(
                j_interp.get("fail_if_contains"), "fail_if_contains", job_id
            ),
            targets=j_targets,
        )

    config = AppConfig(
        base_dir=base_dir,
        config_path=resolved_config,
        settings=settings,
        heartbeat=heartbeat,
        targets=targets,
        jobs=jobs,
        env_map=env_map,
        loaded_files=loaded_files,
    )
    return config, warnings
