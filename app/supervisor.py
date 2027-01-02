"""Out-of-process supervisor for the API server and its Cloudflare Tunnel connector.

Usage::

    python -m app.supervisor                       # default API command (uvicorn)
    python -m app.supervisor -- uvicorn app.main:app --host 127.0.0.1 --port 8000

The supervisor (standard library only) runs two children:

* the API server, probed on ``/health/ready``;
* the tunnel connector (``cloudflared tunnel run`` with the token passed in the
  ``TUNNEL_TOKEN`` environment variable, never on the command line).

The connector is started only after ``--recovery-threshold`` consecutive
ready probes and is stopped as soon as the API is not ready for
``--failure-threshold`` probes, crashes (including SIGSEGV / Windows access
violations), exits, or stops answering (timeouts or a closed listener for
``--hang-timeout`` seconds, after which the API is killed and restarted).
A replica whose primary is down still answers ready -- guest mode -- so it
stays exposed. Crashes and connector launch failures are retried with
exponential backoff; SIGTERM/SIGINT stop the connector first,
then the API. The API child's environment carries ``YABUS_SUPERVISED=1`` and
an empty ``CLOUDFLARED_TUNNEL_TOKEN`` (which the API's ``.env`` loader never
overrides), so the embedded tunnel in ``app.main`` never starts alongside the
supervised connector. The supervisor itself reads the token from the
environment or the project's ``.env`` (environment first, exactly like the API).

A JSON status file (``--status-file`` / ``YABUS_SUPERVISOR_STATUS_FILE``) is
rewritten atomically every cycle; the API reads it for ``/api/v1/service-status``.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import shlex
import signal
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

LOGGER = logging.getLogger("yabus.supervisor")

_WINDOWS = os.name == "nt"
# NTSTATUS codes a crashed Windows process exits with.
_WINDOWS_EXIT_CODES = {
    0xC0000005: "ACCESS_VIOLATION",
    0xC00000FD: "STACK_OVERFLOW",
    0xC0000409: "STACK_BUFFER_OVERRUN",
    0xC000001D: "ILLEGAL_INSTRUCTION",
    0xC0000374: "HEAP_CORRUPTION",
    0xC000013A: "CONTROL_C_EXIT",
}
_CRASH_SIGNALS = {"SIGSEGV", "SIGBUS", "SIGILL", "SIGFPE", "SIGABRT"}


def describe_exit(returncode: int | None) -> dict[str, Any]:
    """Decode a child's exit status, including crash signals."""
    if returncode is None:
        return {"code": None, "signal": None, "crash": False}
    info: dict[str, Any] = {"code": returncode, "signal": None, "crash": False}
    unsigned = returncode & 0xFFFFFFFF
    if unsigned in _WINDOWS_EXIT_CODES:
        info["signal"] = _WINDOWS_EXIT_CODES[unsigned]
        info["crash"] = unsigned != 0xC000013A
        return info
    if returncode < 0:
        try:
            name = signal.Signals(-returncode).name
        except ValueError:
            name = f"SIG{-returncode}"
        info["signal"] = name
        info["crash"] = name in _CRASH_SIGNALS
        return info
    if 128 < returncode < 160:
        # A shell wrapper reports "killed by signal N" as 128 + N.
        try:
            name = signal.Signals(returncode - 128).name
        except ValueError:
            name = None
        if name:
            info["signal"] = name
            info["crash"] = name in _CRASH_SIGNALS
    return info


def _set_parent_death_signal(parent: int, required: bool) -> None:  # pragma: no cover - Linux only
    """Linux: have the kernel SIGTERM the child if the supervisor dies."""
    try:
        import ctypes

        libc = ctypes.CDLL(None, use_errno=True)
        if libc.prctl(1, signal.SIGTERM, 0, 0, 0) != 0 and required:  # PR_SET_PDEATHSIG
            os._exit(1)
        if os.getppid() != parent:
            os._exit(1)
    except Exception:
        if required:
            os._exit(1)


class ManagedProcess:
    """One supervised child with a waiter thread that reports exits at once."""

    def __init__(self, name: str, wake: threading.Event, *, capture_output: bool = False) -> None:
        self.name = name
        self._wake = wake
        self._capture_output = capture_output
        self.process: subprocess.Popen | None = None
        self.started_at: float | None = None
        self.restarts = 0
        self.last_exit: dict[str, Any] | None = None
        self.expected_stop = False
        self._lock = threading.Lock()

    @property
    def running(self) -> bool:
        process = self.process
        return process is not None and process.poll() is None

    @property
    def pid(self) -> int | None:
        return self.process.pid if self.running else None

    def start(self, command: list[str], env: dict[str, str]) -> None:
        kwargs: dict[str, Any] = {"env": env}
        if _WINDOWS:
            kwargs["creationflags"] = subprocess.CREATE_NEW_PROCESS_GROUP
        else:
            kwargs["start_new_session"] = True
            if sys.platform.startswith("linux"):
                parent = os.getpid()
                fenced = "YABUS_TREE_FD" in env
                if fenced:
                    kwargs["pass_fds"] = (int(env["YABUS_TREE_FD"]),)
                kwargs["preexec_fn"] = lambda: _set_parent_death_signal(parent, fenced)
        if self._capture_output:
            kwargs.update(stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
        with self._lock:
            self.expected_stop = False
            self.process = subprocess.Popen(command, **kwargs)
            self.started_at = time.monotonic()
        LOGGER.info("child started name=%s pid=%s", self.name, self.process.pid)
        process = self.process
        threading.Thread(
            target=self._wait, args=(process,), name=f"{self.name}-waiter", daemon=True
        ).start()
        if self._capture_output and process.stderr is not None:
            # Keep draining: a full pipe would block the child.
            threading.Thread(
                target=self._drain, args=(process,), name=f"{self.name}-stderr", daemon=True
            ).start()

    def _drain(self, process: subprocess.Popen) -> None:
        assert process.stderr is not None
        for raw in iter(process.stderr.readline, b""):
            line = raw.decode("utf-8", "replace").rstrip()
            if line:
                LOGGER.info("child output name=%s line=%s", self.name, line[:1000])
        process.stderr.close()

    def _wait(self, process: subprocess.Popen) -> None:
        returncode = process.wait()
        info = describe_exit(returncode)
        with self._lock:
            if process is self.process:
                self.last_exit = {**info, "at": int(time.time()), "expected": self.expected_stop}
        level = logging.INFO if self.expected_stop else logging.ERROR
        LOGGER.log(
            level,
            "child exited name=%s pid=%s code=%s signal=%s crash=%s expected=%s",
            self.name,
            process.pid,
            info["code"],
            info["signal"],
            info["crash"],
            self.expected_stop,
        )
        self._wake.set()

    def stop(self, grace: float) -> None:
        """Graceful stop, then kill the whole process tree after ``grace``."""
        process = self.process
        if process is None or process.poll() is not None:
            return
        self.expected_stop = True
        try:
            if _WINDOWS:
                process.send_signal(signal.CTRL_BREAK_EVENT)
            else:
                os.killpg(process.pid, signal.SIGTERM)
        except (OSError, ValueError):
            pass
        try:
            process.wait(timeout=grace)
            return
        except subprocess.TimeoutExpired:
            LOGGER.warning("child did not stop in time; killing name=%s pid=%s", self.name, process.pid)
        self.kill()

    def kill(self) -> None:
        process = self.process
        if process is None or process.poll() is not None:
            return
        self.expected_stop = True
        try:
            if _WINDOWS:
                subprocess.run(
                    ["taskkill", "/T", "/F", "/PID", str(process.pid)],
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                    check=False,
                )
            else:
                os.killpg(process.pid, signal.SIGKILL)
        except OSError:
            pass
        try:
            process.wait(timeout=10)
        except subprocess.TimeoutExpired:  # pragma: no cover
            process.kill()

    def status(self) -> dict[str, Any]:
        return {
            "running": self.running,
            "pid": self.pid,
            "restarts": self.restarts,
            "last_exit": self.last_exit,
        }


def probe(url: str, timeout: float) -> str:
    """Return "ready", "not_ready", "timeout" or "down"."""
    request = urllib.request.Request(url, headers={"User-Agent": "yabus-supervisor"})
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            return "ready" if response.status == 200 else "not_ready"
    except urllib.error.HTTPError:
        return "not_ready"
    except TimeoutError:
        return "timeout"
    except urllib.error.URLError as exc:
        if isinstance(exc.reason, TimeoutError) or "timed out" in str(exc.reason):
            return "timeout"
        return "down"
    except OSError as exc:
        return "timeout" if "timed out" in str(exc) else "down"


class Supervisor:
    def __init__(
        self,
        *,
        api_command: list[str] | None,
        connector_command: list[str] | None,
        ready_url: str,
        connector_env: dict[str, str],
        api_env: dict[str, str],
        interval: float = 2.0,
        failure_threshold: int = 3,
        recovery_threshold: int = 3,
        hang_timeout: float = 15.0,
        startup_timeout: float = 300.0,
        probe_timeout: float = 5.0,
        restart_backoff_max: float = 60.0,
        stop_grace: float = 20.0,
        status_file: Path | None = None,
    ) -> None:
        self.api_command = api_command
        self.connector_command = connector_command
        self.ready_url = ready_url
        self.connector_env = connector_env
        self.api_env = api_env
        self.interval = interval
        self.failure_threshold = failure_threshold
        self.recovery_threshold = recovery_threshold
        self.hang_timeout = hang_timeout
        self.startup_timeout = startup_timeout
        self.probe_timeout = min(probe_timeout, max(0.5, hang_timeout / 2))
        self.restart_backoff_max = restart_backoff_max
        self.stop_grace = stop_grace
        self.status_file = status_file
        self.wake = threading.Event()
        self.stop_requested = threading.Event()
        self.api = ManagedProcess("api", self.wake)
        self.connector = ManagedProcess("connector", self.wake, capture_output=True)
        self.state = "starting"
        self.consecutive_ready = 0
        self.consecutive_failures = 0
        self.last_probe: str | None = None
        self.last_answer_at: float | None = None
        self.ever_ready = False
        self._api_restart_at: float | None = None
        self._api_failures = 0
        self._connector_restart_at = 0.0
        self._connector_failures = 0
        self._connector_start_error: str | None = None

    # -- decisions -------------------------------------------------------------
    def _backoff(self, failures: int) -> float:
        # A broken connector can be absent indefinitely. Cap the exponent
        # before computing the delay, not just the resulting float.
        return min(self.restart_backoff_max, 2.0 ** min(30, max(0, failures - 1)))

    def _unexpose(self, reason: str) -> None:
        if self.connector.running:
            LOGGER.warning("stopping connector reason=%s", reason)
            self.connector.stop(grace=min(self.stop_grace, 10.0))

    def _restart_api(self, reason: str) -> None:
        """Unexpose and kill the API; the next cycle schedules the restart."""
        self._unexpose(reason)
        LOGGER.error("killing api reason=%s", reason)
        self.api.kill()
        self.consecutive_ready = 0
        self.ever_ready = False
        self.last_answer_at = None

    def step(self) -> None:
        """One supervision cycle (also called directly by tests)."""
        now = time.monotonic()
        managed_api = self.api_command is not None

        if managed_api and not self.api.running:
            if self.api.process is not None:
                if self._api_restart_at is None:
                    # Exit just noticed (crash, clean exit or our own kill):
                    # take the node out of rotation first, then back off.
                    self._unexpose("api_exited")
                    self._api_failures += 1
                    delay = self._backoff(self._api_failures)
                    self._api_restart_at = now + delay
                    self.consecutive_ready = 0
                    self.ever_ready = False
                    LOGGER.error("api restart scheduled delay_s=%.1f", delay)
                if now < self._api_restart_at:
                    self.state = "api_down"
                    return
                self.api.restarts += 1
            self._api_restart_at = None
            self.api.start(self.api_command, self.api_env)
            self.consecutive_ready = 0
            self.state = "starting"

        result = probe(self.ready_url, self.probe_timeout)
        self.last_probe = result
        if result in ("ready", "not_ready"):
            self.last_answer_at = now
        if result == "ready":
            self.consecutive_ready += 1
            self.consecutive_failures = 0
            self.ever_ready = True
            self._api_failures = 0
        else:
            self.consecutive_ready = 0
            self.consecutive_failures += 1

        # A closed listener and a stalled accept loop both leave a live but
        # silent process. A responsive 503 is different: withdraw, don't kill.
        if managed_api and self.api.running:
            started = self.api.started_at or now
            if self.ever_ready and result in ("timeout", "down"):
                silent_since = self.last_answer_at or started
                if now - silent_since >= self.hang_timeout:
                    self._restart_api("api_hang" if result == "timeout" else "listener_down")
                    self.state = "api_hung" if result == "timeout" else "api_down"
                    return
            elif not self.ever_ready and now - started >= self.startup_timeout:
                self._restart_api("api_startup_timeout")
                self.state = "api_down"
                return

        if self.consecutive_failures >= self.failure_threshold or (
            not self.ever_ready and result != "ready"
        ):
            self._unexpose(f"api_{result}")
            self.state = "degraded" if self.ever_ready else "starting"
        elif self.consecutive_ready >= self.recovery_threshold:
            self._supervise_connector(now)
            self.state = "serving" if self.connector.running or self.connector_command is None else "exposing"

    def _schedule_connector_restart(self, now: float) -> None:
        self._connector_failures += 1
        delay = self._backoff(self._connector_failures)
        self._connector_restart_at = now + delay
        LOGGER.error(
            "connector restart scheduled reason=%s delay_s=%.1f",
            self._connector_start_error or "exited", delay,
        )

    def _trial_exposable(self) -> bool:
        journal = self.api_env.get("YABUS_JOURNAL")
        if not journal:
            return True
        try:
            data = json.loads(Path(journal).read_bytes())
            return data["current"] == self.api_env["YABUS_RELEASE"] and (
                data["pending"] is None or data["pending"].get("expose") is True
            )
        except (OSError, ValueError, KeyError, TypeError, AttributeError):
            return False

    def _supervise_connector(self, now: float) -> None:
        if self.connector_command is None:
            return
        if not self._trial_exposable():
            self._unexpose("deployment_hold")
            return
        if self.connector.running:
            if self.connector.started_at and now - self.connector.started_at > 60:
                self._connector_failures = 0
            return
        if self._connector_restart_at:
            # A failed Popen has no process handle but still needs backoff.
            if now < self._connector_restart_at:
                return
            self.connector.restarts += 1
            self._connector_restart_at = 0.0
        elif self.connector.process is not None and not self.connector.expected_stop:
            self._schedule_connector_restart(now)
            return
        LOGGER.info("api ready; starting connector")
        try:
            self.connector.start(self.connector_command, self.connector_env)
        except (OSError, subprocess.SubprocessError) as exc:
            # Don't surface the command, environment or executable path.
            self._connector_start_error = type(exc).__name__
            self._schedule_connector_restart(time.monotonic())
        else:
            self._connector_start_error = None

    # -- status ------------------------------------------------------------------
    def status(self) -> dict[str, Any]:
        return {
            "state": self.state,
            "updated_at": time.time(),
            "supervisor_pid": os.getpid(),
            "api": {
                **self.api.status(),
                "managed": self.api_command is not None,
                "last_probe": self.last_probe,
                "consecutive_ready": self.consecutive_ready,
                "consecutive_failures": self.consecutive_failures,
            },
            "connector": {
                **self.connector.status(),
                "configured": self.connector_command is not None,
                "last_start_error": self._connector_start_error,
            },
        }

    def write_status(self) -> None:
        if self.status_file is None:
            return
        try:
            self.status_file.parent.mkdir(parents=True, exist_ok=True)
            temp = self.status_file.with_name(f".{self.status_file.name}.{os.getpid()}.tmp")
            temp.write_text(json.dumps(self.status()), encoding="utf-8")
            os.replace(temp, self.status_file)
        except OSError as exc:
            LOGGER.warning("status file write failed: %s", exc)

    # -- main loop ---------------------------------------------------------------
    def run(self) -> int:
        LOGGER.info(
            "supervisor started ready_url=%s connector=%s",
            self.ready_url,
            "configured" if self.connector_command else "none",
        )
        try:
            while not self.stop_requested.is_set():
                self.step()
                self.write_status()
                if self.api_env.get("YABUS_JOURNAL") and (
                    self._api_failures >= 3 or self._connector_failures >= 5
                ):
                    LOGGER.error("managed restart budget exhausted")
                    return 1
                self.wake.wait(timeout=self.interval)
                self.wake.clear()
        finally:
            self.shutdown()
        return 0

    def request_stop(self, *_args) -> None:
        self.stop_requested.set()
        self.wake.set()

    def shutdown(self) -> None:
        self.state = "stopping"
        self.write_status()
        # Connector first, so no traffic is routed to an API that is going away.
        self.connector.stop(grace=min(self.stop_grace, 10.0))
        self.api.stop(grace=self.stop_grace)
        self.state = "stopped"
        self.write_status()
        LOGGER.info("supervisor stopped")


def _resolve_cloudflared(env: dict[str, str]) -> str:
    explicit = env.get("CLOUDFLARED_PATH")
    if explicit:
        return explicit
    from pycloudflared.util import download, get_info

    return download(get_info())


PROJECT_DIR = Path(__file__).resolve().parent.parent


def load_supervisor_env(environ: dict[str, str], dotenv_path: Path | None) -> dict[str, str]:
    """Configuration the supervisor acts on: the project's ``.env`` overlaid by
    the process environment -- the same precedence the API applies."""
    from app.config import read_dotenv

    values = read_dotenv(dotenv_path) if dotenv_path is not None else {}
    values.update(environ)
    return values


def build_connector(
    config_env: dict[str, str], process_env: dict[str, str] | None = None
) -> tuple[list[str] | None, dict[str, str]]:
    """Connector command and environment.

    ``config_env`` (process environment + ``.env``) decides the token and the
    binary; the child inherits only ``process_env`` (other ``.env`` secrets
    are not handed to cloudflared) plus ``TUNNEL_TOKEN``.
    """
    process_env = config_env if process_env is None else process_env
    override = config_env.get("SUPERVISOR_CONNECTOR_COMMAND")
    connector_env = {k: v for k, v in process_env.items() if k != "CLOUDFLARED_TUNNEL_TOKEN"}
    token = config_env.get("CLOUDFLARED_TUNNEL_TOKEN")
    if override:
        if token:
            connector_env["TUNNEL_TOKEN"] = token
        return shlex.split(override, posix=not _WINDOWS), connector_env
    if not token:
        return None, connector_env
    connector_env["TUNNEL_TOKEN"] = token
    command = [_resolve_cloudflared(config_env), "tunnel", "--no-autoupdate", "run"]
    return command, connector_env


def build_api_env(env: dict[str, str], status_file: Path | None) -> dict[str, str]:
    """Environment of the supervised API process.

    The supervisor owns the connector; the API must never start its embedded
    one. Merely removing ``CLOUDFLARED_TUNNEL_TOKEN`` is not enough because the
    API's ``.env`` loading refills absent variables, so the token is set to an
    empty string (``.env`` never overrides a set variable) and the process is
    marked supervised, which ``app.main`` honours regardless of the token.
    """
    from app.config import SUPERVISED_ENV_VAR

    api_env = dict(env)
    api_env["CLOUDFLARED_TUNNEL_TOKEN"] = ""
    api_env[SUPERVISED_ENV_VAR] = "1"
    if status_file is not None:
        api_env["YABUS_SUPERVISOR_STATUS_FILE"] = str(status_file)
    return api_env


def parse_args(argv: list[str], env: dict[str, str] | None = None) -> argparse.Namespace:
    env = dict(os.environ) if env is None else env
    if "--" in argv:
        index = argv.index("--")
        own, api_command = argv[:index], argv[index + 1 :]
    else:
        own, api_command = argv, []
    parser = argparse.ArgumentParser(prog="python -m app.supervisor")
    host = env.get("API_HOST", "127.0.0.1")
    port = env.get("API_PORT", "8000")
    probe_host = "127.0.0.1" if host in ("0.0.0.0", "::", "") else host
    parser.add_argument("--ready-url", default=env.get("SUPERVISOR_READY_URL", f"http://{probe_host}:{port}/health/ready"))
    parser.add_argument("--interval", type=float, default=float(env.get("SUPERVISOR_INTERVAL", "2")))
    parser.add_argument("--failure-threshold", type=int, default=int(env.get("SUPERVISOR_FAILURE_THRESHOLD", "3")))
    parser.add_argument("--recovery-threshold", type=int, default=int(env.get("SUPERVISOR_RECOVERY_THRESHOLD", "3")))
    parser.add_argument("--hang-timeout", type=float, default=float(env.get("SUPERVISOR_HANG_TIMEOUT", "15")))
    parser.add_argument("--startup-timeout", type=float, default=float(env.get("SUPERVISOR_STARTUP_TIMEOUT", "300")))
    parser.add_argument("--stop-grace", type=float, default=float(env.get("SUPERVISOR_STOP_GRACE", "20")))
    parser.add_argument("--status-file", default=env.get("YABUS_SUPERVISOR_STATUS_FILE", ""))
    parser.add_argument("--no-api", action="store_true", help="only supervise the connector (API managed elsewhere)")
    args = parser.parse_args(own)
    if args.no_api:
        args.api_command = None
    else:
        args.api_command = api_command or [
            sys.executable, "-m", "uvicorn", "app.main:app", "--host", host, "--port", port,
        ]
    return args


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s level=%(levelname)s logger=%(name)s %(message)s",
    )
    process_env = dict(os.environ)
    # Read the token (and every supervisor setting) the way the API would: a
    # token kept only in .env must start the supervised connector, not an
    # embedded one inside the API.
    shared = Path(process_env.get("YABUS_SHARED_DIR") or PROJECT_DIR)
    config_env = load_supervisor_env(process_env, shared / ".env")
    if process_env.get("YABUS_JOURNAL"):
        # Check identity before starting a process that could migrate app.db.
        if (config_env.get("SERVER_NODE_ID") != process_env.get("LAUNCHER_NODE")
                or config_env.get("SERVER_ROLE") != process_env.get("LAUNCHER_ROLE")
                or not config_env.get("CLOUDFLARED_PATH") or not config_env.get("CLOUDFLARED_TUNNEL_TOKEN")
                or config_env.get("SUPERVISOR_CONNECTOR_COMMAND")):
            raise SystemExit("Invalid managed node configuration")
    args = parse_args(list(sys.argv[1:] if argv is None else argv), config_env)
    connector_command, connector_env = build_connector(config_env, process_env)
    status_file = Path(args.status_file).resolve() if args.status_file else None
    api_env = build_api_env(process_env, status_file)
    supervisor = Supervisor(
        api_command=args.api_command,
        connector_command=connector_command,
        ready_url=args.ready_url,
        connector_env=connector_env,
        api_env=api_env,
        interval=args.interval,
        failure_threshold=args.failure_threshold,
        recovery_threshold=args.recovery_threshold,
        hang_timeout=args.hang_timeout,
        startup_timeout=args.startup_timeout,
        stop_grace=args.stop_grace,
        status_file=status_file,
    )
    signal.signal(signal.SIGINT, supervisor.request_stop)
    signal.signal(signal.SIGTERM, supervisor.request_stop)
    if _WINDOWS and hasattr(signal, "SIGBREAK"):
        signal.signal(signal.SIGBREAK, supervisor.request_stop)
    return supervisor.run()


if __name__ == "__main__":
    raise SystemExit(main())
