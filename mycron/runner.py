"""Job execution runners (URL, Python with optional venv, and shell commands) with PGID timeouts, retries, and assertions."""

from __future__ import annotations

import base64
import os
import shlex
import signal
import socket
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, List, Mapping, Optional, Sequence, Tuple

from .config import JobConfig


class RunnerError(Exception):
    """Raised when a job cannot be prepared for execution."""


@dataclass
class RunOutcome:
    status: str  # "ok" | "error" | "timeout"
    started_at: float
    finished_at: float
    duration_ms: int
    attempts: int
    exit_code: Optional[int]
    error_message: str
    output: str


def expand_path(raw_path: str, base_dir: Path) -> Path:
    expanded = os.path.expandvars(os.path.expanduser(raw_path))
    p = Path(expanded)
    if not p.is_absolute():
        p = base_dir / p
    return p.resolve()


def resolve_python_interpreter(venv_str: Optional[str], base_dir: Path) -> str:
    """Resolve Python interpreter from an optional virtualenv path, or fall back to sys.executable."""
    if not venv_str:
        return sys.executable

    venv_path = expand_path(venv_str, base_dir)
    if venv_path.is_file():
        return str(venv_path)

    candidates = [
        venv_path / "bin" / "python3",
        venv_path / "bin" / "python",
        venv_path / "Scripts" / "python.exe",
    ]
    for candidate in candidates:
        if candidate.is_file():
            return str(candidate)

    raise RunnerError(f"Virtualenv Python interpreter not found under: {venv_path}")


def _parse_args(args: object) -> List[str]:
    if isinstance(args, list):
        return [str(a) for a in args]
    if isinstance(args, str):
        if not args.strip():
            return []
        return shlex.split(args, posix=(os.name != "nt"))
    return []


def _kill_process_tree(proc: subprocess.Popen) -> None:
    if proc.poll() is not None:
        return
    if os.name == "posix":
        try:
            os.killpg(proc.pid, signal.SIGTERM)
        except ProcessLookupError:
            return
        except OSError:
            proc.terminate()
        deadline = time.monotonic() + 3.0
        while time.monotonic() < deadline:
            if proc.poll() is not None:
                return
            time.sleep(0.1)
        try:
            os.killpg(proc.pid, signal.SIGKILL)
        except OSError:
            proc.kill()
    else:
        try:
            subprocess.run(
                ["taskkill", "/PID", str(proc.pid), "/T", "/F"],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                timeout=5,
                check=False,
            )
        except Exception:
            proc.kill()
    try:
        proc.wait(timeout=2)
    except Exception:
        pass


def _run_subprocess(
    cmd: Sequence[str] | str,
    *,
    shell: bool,
    cwd: Path,
    env: Dict[str, str],
    timeout_sec: int,
    stream_to_console: bool,
) -> Tuple[str, Optional[int], str]:
    """Execute a subprocess in its own process group with hard timeout and optional live streaming.

    Returns (status, exit_code, combined_output).
    """
    popen_kwargs: Dict[str, object] = {
        "cwd": str(cwd),
        "env": env,
        "stdin": subprocess.DEVNULL,
        "stdout": subprocess.PIPE,
        "stderr": subprocess.STDOUT,
        "text": True,
        "encoding": "utf-8",
        "errors": "replace",
        "bufsize": 1,
        "shell": shell,
    }
    if os.name == "posix":
        popen_kwargs["start_new_session"] = True
        if shell and Path("/bin/bash").is_file():
            popen_kwargs["executable"] = "/bin/bash"
    else:
        popen_kwargs["creationflags"] = subprocess.CREATE_NEW_PROCESS_GROUP

    proc = subprocess.Popen(cmd, **popen_kwargs)  # type: ignore[arg-type]
    chunks: List[str] = []

    def _reader() -> None:
        if proc.stdout is None:
            return
        try:
            for line in iter(proc.stdout.readline, ""):
                chunks.append(line)
                if stream_to_console:
                    sys.stdout.write(line)
                    sys.stdout.flush()
        except Exception:
            pass
        finally:
            try:
                proc.stdout.close()
            except Exception:
                pass

    reader_thread = threading.Thread(target=_reader, daemon=True)
    reader_thread.start()

    timed_out = False
    try:
        proc.wait(timeout=timeout_sec)
    except subprocess.TimeoutExpired:
        timed_out = True
        _kill_process_tree(proc)
    finally:
        reader_thread.join(timeout=2.0)

    output = "".join(chunks)
    if timed_out:
        return "timeout", proc.returncode, output
    code = proc.returncode if proc.returncode is not None else 1
    return ("ok" if code == 0 else "error"), code, output


def _run_url_once(
    job: JobConfig, *, stream_to_console: bool
) -> Tuple[str, Optional[int], str, str]:
    assert job.url is not None
    parts = urllib.parse.urlsplit(job.url)
    headers: Dict[str, str] = {"User-Agent": "myCron/2.0"}
    headers.update(job.headers)

    clean_url = job.url
    if parts.username is not None:
        user = urllib.parse.unquote(parts.username)
        password = urllib.parse.unquote(parts.password or "")
        host = parts.hostname or ""
        if ":" in host and not host.startswith("["):
            host = f"[{host}]"
        netloc = f"{host}:{parts.port}" if parts.port else host
        clean_url = urllib.parse.urlunsplit(
            (parts.scheme, netloc, parts.path, parts.query, parts.fragment)
        )
        if not any(k.lower() == "authorization" for k in headers):
            token = base64.b64encode(f"{user}:{password}".encode("utf-8")).decode(
                "ascii"
            )
            headers["Authorization"] = f"Basic {token}"

    data = job.body.encode("utf-8") if job.body is not None else None
    req = urllib.request.Request(
        clean_url, data=data, headers=headers, method=job.method
    )

    try:
        with urllib.request.urlopen(req, timeout=job.timeout_sec) as resp:
            status_code = int(resp.getcode() or 200)
            body = resp.read().decode("utf-8", errors="replace")
    except urllib.error.HTTPError as exc:
        status_code = int(exc.code)
        try:
            body = exc.read().decode("utf-8", errors="replace")
        except Exception:
            body = ""
        try:
            exc.close()
        except Exception:
            pass
        if stream_to_console and body:
            sys.stdout.write(body + ("\n" if not body.endswith("\n") else ""))
            sys.stdout.flush()
        allowed = (
            job.expect_status
            if job.expect_status is not None
            else list(range(200, 300))
        )
        if status_code not in allowed:
            return "error", status_code, body, f"HTTP {status_code}: {exc.reason}"
        return "ok", status_code, body, ""
    except urllib.error.URLError as exc:
        reason = exc.reason
        if isinstance(reason, (TimeoutError, socket.timeout)) or "timed out" in str(
            reason
        ).lower():
            return "timeout", None, "", f"HTTP timeout after {job.timeout_sec}s: {reason}"
        return "error", None, "", f"URL error: {reason}"
    except (TimeoutError, socket.timeout) as exc:
        return "timeout", None, "", f"HTTP timeout after {job.timeout_sec}s: {exc}"
    except Exception as exc:
        return "error", None, "", f"Request error: {exc}"

    if stream_to_console and body:
        sys.stdout.write(body + ("\n" if not body.endswith("\n") else ""))
        sys.stdout.flush()

    allowed = (
        job.expect_status if job.expect_status is not None else list(range(200, 300))
    )
    if status_code not in allowed:
        return "error", status_code, body, f"Unexpected HTTP status {status_code}"
    return "ok", status_code, body, ""


def _run_python_once(
    job: JobConfig,
    base_dir: Path,
    env_map: Mapping[str, str],
    *,
    stream_to_console: bool,
) -> Tuple[str, Optional[int], str, str]:
    assert job.python is not None
    script_path = expand_path(job.python, base_dir)
    if not script_path.is_file():
        return "error", None, "", f"Python script not found: {script_path}"

    try:
        interpreter = resolve_python_interpreter(job.venv, base_dir)
    except RunnerError as exc:
        return "error", None, "", str(exc)

    cwd = expand_path(job.cwd, base_dir) if job.cwd else script_path.parent
    if not cwd.is_dir():
        return "error", None, "", f"Working directory not found: {cwd}"

    env = dict(os.environ)
    env.update(env_map)
    env["PYTHONUNBUFFERED"] = "1"
    env.update(job.env)

    argv = [interpreter, str(script_path), *_parse_args(job.args)]
    status, code, output = _run_subprocess(
        argv,
        shell=False,
        cwd=cwd,
        env=env,
        timeout_sec=job.timeout_sec,
        stream_to_console=stream_to_console,
    )
    if status == "timeout":
        return "timeout", code, output, f"Timed out after {job.timeout_sec}s"
    if status != "ok":
        return "error", code, output, f"Process exited with code {code}"
    return "ok", code, output, ""


def _run_command_once(
    job: JobConfig,
    base_dir: Path,
    env_map: Mapping[str, str],
    *,
    stream_to_console: bool,
) -> Tuple[str, Optional[int], str, str]:
    assert job.command is not None
    cwd = expand_path(job.cwd, base_dir) if job.cwd else base_dir
    if not cwd.is_dir():
        return "error", None, "", f"Working directory not found: {cwd}"

    env = dict(os.environ)
    env.update(env_map)
    env["PYTHONUNBUFFERED"] = "1"
    env.update(job.env)

    shell = isinstance(job.command, str)
    cmd = job.command if isinstance(job.command, str) else [str(x) for x in job.command]
    status, code, output = _run_subprocess(
        cmd,
        shell=shell,
        cwd=cwd,
        env=env,
        timeout_sec=job.timeout_sec,
        stream_to_console=stream_to_console,
    )
    if status == "timeout":
        return "timeout", code, output, f"Timed out after {job.timeout_sec}s"
    if status != "ok":
        return "error", code, output, f"Command exited with code {code}"
    return "ok", code, output, ""


def check_assertions(job: JobConfig, output: str) -> Optional[str]:
    """Return error message if expect_contains or fail_if_contains fails, else None."""
    for expected in job.expect_contains:
        if expected not in output:
            return f"Assertion failed: expected output to contain {expected!r}"
    for forbidden in job.fail_if_contains:
        if forbidden in output:
            return f"Assertion failed: output matched fail_if_contains {forbidden!r}"
    return None


def execute_job(
    job: JobConfig,
    base_dir: Path,
    env_map: Mapping[str, str],
    *,
    stream_to_console: bool = False,
) -> RunOutcome:
    """Execute a job with configured retries and output assertions."""
    max_attempts = 1 + max(0, job.retries)
    overall_start = time.time()
    last_status = "error"
    last_code: Optional[int] = None
    last_output = ""
    last_error = ""

    for attempt in range(1, max_attempts + 1):
        if job.job_type == "url":
            status, code, output, err = _run_url_once(
                job, stream_to_console=stream_to_console
            )
        elif job.job_type == "python":
            status, code, output, err = _run_python_once(
                job, base_dir, env_map, stream_to_console=stream_to_console
            )
        else:
            status, code, output, err = _run_command_once(
                job, base_dir, env_map, stream_to_console=stream_to_console
            )

        if status == "ok":
            assertion_err = check_assertions(job, output)
            if assertion_err is not None:
                status = "error"
                err = assertion_err

        last_status = status
        last_code = code
        last_output = output
        last_error = err

        if status == "ok":
            finished = time.time()
            return RunOutcome(
                status="ok",
                started_at=overall_start,
                finished_at=finished,
                duration_ms=int((finished - overall_start) * 1000),
                attempts=attempt,
                exit_code=last_code,
                error_message="",
                output=last_output,
            )

        if attempt < max_attempts and job.retry_delay_sec > 0:
            if stream_to_console:
                print(
                    f"[myCron] Attempt {attempt}/{max_attempts} failed ({err}); retrying in {job.retry_delay_sec}s..."
                )
            time.sleep(job.retry_delay_sec)

    finished = time.time()
    return RunOutcome(
        status=last_status,
        started_at=overall_start,
        finished_at=finished,
        duration_ms=int((finished - overall_start) * 1000),
        attempts=max_attempts,
        exit_code=last_code,
        error_message=last_error,
        output=last_output,
    )
