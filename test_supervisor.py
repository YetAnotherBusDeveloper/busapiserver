"""Tunnel supervisor with real child processes: readiness, crash, hang, shutdown."""

from __future__ import annotations

import os
import signal
import socket
import sys
import tempfile
import textwrap
import time
import unittest
from pathlib import Path
from unittest import mock

from fastapi.testclient import TestClient

import app.main as app_main
from app.config import SUPERVISED_ENV_VAR, load_dotenv
from app.db import set_db_path_overrides
from app.supervisor import (
    Supervisor,
    build_api_env,
    build_connector,
    describe_exit,
    load_supervisor_env,
    parse_args,
)
from cluster_test_utils import make_settings, primary_config

FAKE_API = textwrap.dedent(
    """
    import ctypes, os, sys, time
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

    # Only the disposable API process crashes. Don't let a Windows error
    # dialog turn that crash into a hang or leave core files in the checkout.
    if os.name == "nt":
        kernel = ctypes.windll.kernel32
        kernel.SetErrorMode(kernel.GetErrorMode() | 0x0002)  # SEM_NOGPFAULTERRORBOX
    else:
        import resource
        resource.setrlimit(resource.RLIMIT_CORE, (0, 0))

    port, mode_file = int(sys.argv[1]), sys.argv[2]

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_GET(self):
            mode = open(mode_file).read().strip()
            if mode == "segv":
                # A real SIGSEGV / access violation (a direct read, not a ctypes
                # foreign call, which Windows would turn into an OSError).
                ctypes.c_int.from_address(16).value
            if mode == "exit":
                os._exit(3)
            if mode == "hang":
                time.sleep(3600)
            if mode == "close_listener":
                self.server.shutdown()
                return
            self.send_response(200 if mode == "ready" else 503)
            self.end_headers()
            self.wfile.write(b"{}")

    with ThreadingHTTPServer(("127.0.0.1", port), Handler) as server:
        server.serve_forever(poll_interval=0.05)
    time.sleep(3600)  # listener closed, but process still alive
    """
)

FAKE_CONNECTOR = "import sys, time; sys.stderr.write('connector up\\n'); sys.stderr.flush(); time.sleep(3600)"


def _free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


class SupervisorProcessTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        root = Path(self._tmp.name)
        self.mode_file = root / "mode"
        self.set_mode("notready")
        script = root / "fake_api.py"
        script.write_text(FAKE_API, encoding="utf-8")
        port = _free_port()
        self.status_file = root / "status.json"
        child_env = {
            key: os.environ[key] for key in ("PATH", "SYSTEMROOT", "TEMP", "TMP")
            if key in os.environ
        }
        self.supervisor = Supervisor(
            api_command=[sys.executable, str(script), str(port), str(self.mode_file)],
            connector_command=[sys.executable, "-c", FAKE_CONNECTOR],
            ready_url=f"http://127.0.0.1:{port}/health/ready",
            connector_env=child_env,
            api_env=child_env,
            interval=0.1,
            failure_threshold=2,
            recovery_threshold=2,
            hang_timeout=1.5,
            startup_timeout=20,
            restart_backoff_max=1.0,
            stop_grace=3,
            status_file=self.status_file,
        )

    def tearDown(self) -> None:
        self.supervisor.shutdown()
        self._tmp.cleanup()

    def set_mode(self, mode: str) -> None:
        self.mode_file.write_text(mode, encoding="utf-8")

    def step_until(self, condition, timeout: float = 20.0) -> None:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            self.supervisor.step()
            self.supervisor.write_status()
            if condition():
                return
            time.sleep(0.1)
        self.fail(f"condition not met; state={self.supervisor.status()}")

    def test_connector_follows_api_readiness_crash_and_shutdown(self) -> None:
        sup = self.supervisor
        self.step_until(lambda: sup.last_probe == "not_ready")
        for _ in range(5):
            sup.step()
        self.assertFalse(sup.connector.running, "connector must wait for readiness")

        self.set_mode("ready")
        self.step_until(lambda: sup.connector.running)
        self.assertEqual(sup.state, "serving")

        self.set_mode("notready")
        self.step_until(lambda: not sup.connector.running)
        self.assertEqual(sup.state, "degraded")

        self.set_mode("ready")
        self.step_until(lambda: sup.connector.running)
        first_pid = sup.api.pid

        # A real segfault in the API process.
        self.set_mode("segv")
        self.step_until(lambda: not sup.api.running and not sup.connector.running)
        last_exit = sup.api.last_exit
        self.assertTrue(last_exit["crash"], last_exit)
        self.assertIn(last_exit["signal"], {"SIGSEGV", "ACCESS_VIOLATION"})

        self.set_mode("ready")
        self.step_until(lambda: sup.api.running and sup.connector.running)
        self.assertNotEqual(sup.api.pid, first_pid)
        self.assertEqual(sup.api.restarts, 1)

        order: list[str] = []
        for name in ("connector", "api"):
            managed = getattr(sup, name)
            original = managed.stop

            def stop(grace, _name=name, _original=original):
                order.append(_name)
                _original(grace)

            managed.stop = stop
        sup.shutdown()
        self.assertEqual(order, ["connector", "api"])
        self.assertFalse(sup.connector.running)
        self.assertFalse(sup.api.running)
        self.assertIn('"state": "stopped"', self.status_file.read_text(encoding="utf-8"))

    def test_hung_api_is_unexposed_killed_and_restarted(self) -> None:
        sup = self.supervisor
        self.set_mode("ready")
        self.step_until(lambda: sup.connector.running)
        hung_pid = sup.api.pid
        self.set_mode("hang")
        self.step_until(lambda: not sup.connector.running and sup.api.pid != hung_pid)
        self.assertTrue(sup.api.last_exit["expected"])  # killed by the supervisor
        self.set_mode("ready")
        self.step_until(lambda: sup.api.running and sup.connector.running)
        self.assertNotEqual(sup.api.pid, hung_pid)

    def test_lost_listener_is_unexposed_killed_and_restarted(self) -> None:
        sup = self.supervisor
        self.set_mode("ready")
        self.step_until(lambda: sup.connector.running)
        first_pid = sup.api.pid
        self.set_mode("close_listener")
        self.step_until(lambda: sup.last_probe == "down")
        self.assertTrue(sup.api.running)
        self.assertEqual(sup.api.pid, first_pid)
        # Windows may report later refusals as timeouts. Keep this regression
        # on the "down" path, with a real live process but no listening socket.
        sup.last_answer_at = time.monotonic() - 2 * sup.hang_timeout
        with mock.patch("app.supervisor.probe", return_value="down"):
            sup.step()
        self.assertFalse(sup.api.running)
        self.assertFalse(sup.connector.running)
        self.set_mode("ready")
        self.step_until(lambda: sup.api.running and sup.connector.running)
        self.assertNotEqual(sup.api.pid, first_pid)
        self.assertEqual(sup.api.restarts, 1)

    def test_connector_launch_failure_retries_without_stopping_api(self) -> None:
        sup = self.supervisor
        command = sup.connector_command
        sup.connector_command = [str(self.mode_file.parent / "missing-connector")]
        self.set_mode("ready")
        self.step_until(lambda: sup._connector_failures == 1)
        api_pid = sup.api.pid
        self.assertIsNotNone(api_pid)
        self.assertFalse(sup.connector.running)
        self.assertEqual(sup.status()["connector"]["last_start_error"], "FileNotFoundError")
        self.assertNotIn("missing-connector", str(sup.status()))
        self.assertEqual(sup._backoff(10_000), sup.restart_backoff_max)
        self.assertGreater(sup._connector_restart_at, time.monotonic())
        sup.step()
        self.assertEqual(sup._connector_failures, 1)
        self.step_until(lambda: sup._connector_failures == 2)
        self.assertEqual(sup.api.pid, api_pid)
        sup.connector_command = command
        self.step_until(lambda: sup.connector.running)
        self.assertEqual(sup.api.pid, api_pid)
        self.assertEqual(sup.api.restarts, 0)
        self.assertEqual(sup.connector.restarts, 2)
        self.assertIsNone(sup.status()["connector"]["last_start_error"])

    def test_responsive_503_is_not_a_dead_listener(self) -> None:
        sup = self.supervisor
        self.set_mode("ready")
        self.step_until(lambda: sup.connector.running)
        first_pid = sup.api.pid
        self.set_mode("notready")
        self.step_until(lambda: not sup.connector.running)
        sup.last_answer_at = time.monotonic() - 2 * sup.hang_timeout
        sup.step()
        self.assertEqual(sup.last_probe, "not_ready")
        self.assertEqual(sup.api.pid, first_pid)
        self.assertEqual(sup.state, "degraded")

    def test_crashed_connector_is_restarted_with_backoff(self) -> None:
        sup = self.supervisor
        sup.connector_command = [sys.executable, "-c", "import time, sys; time.sleep(0.3); sys.exit(1)"]
        self.set_mode("ready")
        self.step_until(lambda: sup.connector.running)
        self.step_until(lambda: sup.connector.restarts >= 2, timeout=30)
        self.assertEqual(sup.connector.last_exit["code"], 1)
        self.assertTrue(sup.api.running)


class SupervisorUnitTests(unittest.TestCase):
    def test_describe_exit_decodes_crashes(self) -> None:
        self.assertEqual(describe_exit(0), {"code": 0, "signal": None, "crash": False})
        if hasattr(signal, "SIGSEGV"):
            self.assertEqual(describe_exit(-signal.SIGSEGV)["signal"], "SIGSEGV")
            self.assertTrue(describe_exit(-signal.SIGSEGV)["crash"])
            self.assertFalse(describe_exit(-signal.SIGTERM)["crash"])
            self.assertEqual(describe_exit(128 + signal.SIGSEGV)["signal"], "SIGSEGV")
        self.assertEqual(describe_exit(0xC0000005)["signal"], "ACCESS_VIOLATION")
        self.assertTrue(describe_exit(0xC0000005)["crash"])
        self.assertTrue(describe_exit(-1073741819)["crash"])  # signed form of 0xC0000005

    def test_token_reaches_only_the_connector_and_never_argv(self) -> None:
        env = {"CLOUDFLARED_TUNNEL_TOKEN": "secret-token", "CLOUDFLARED_PATH": "cloudflared", "PATH": "x"}
        command, connector_env = build_connector(env)
        self.assertEqual(command, ["cloudflared", "tunnel", "--no-autoupdate", "run"])
        self.assertNotIn("secret-token", " ".join(command))
        self.assertEqual(connector_env["TUNNEL_TOKEN"], "secret-token")
        self.assertNotIn("CLOUDFLARED_TUNNEL_TOKEN", connector_env)
        api_env = build_api_env(env, Path("status.json"))
        # Blanked (not removed: .env would refill an absent variable) and marked.
        self.assertEqual(api_env["CLOUDFLARED_TUNNEL_TOKEN"], "")
        self.assertEqual(api_env[SUPERVISED_ENV_VAR], "1")
        self.assertEqual(api_env["YABUS_SUPERVISOR_STATUS_FILE"], "status.json")
        self.assertEqual(env["CLOUDFLARED_TUNNEL_TOKEN"], "secret-token")  # input untouched
        self.assertEqual(build_connector({"PATH": "x"})[0], None)


_TUNNEL_KEYS = ("CLOUDFLARED_TUNNEL_TOKEN", SUPERVISED_ENV_VAR)


def _environ_without_tunnel_keys(**extra: str) -> dict[str, str]:
    env = {k: v for k, v in os.environ.items() if k not in _TUNNEL_KEYS}
    env.update(extra)
    return env


class SupervisedTunnelTests(unittest.TestCase):
    """A token kept in .env must start exactly one connector: the supervised one.

    The API re-reads .env on startup (Settings.from_env -> load_dotenv), which
    fills variables absent from its environment, so the supervisor can neither
    rely on removing the token nor on the token being absent from .env.
    """

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)
        self.dotenv = self.root / ".env"
        self.dotenv.write_text(
            "CLOUDFLARED_TUNNEL_TOKEN=dotenv-token\n"
            "CLOUDFLARED_PATH=/opt/cloudflared\n"
            "TDX_CLIENT_SECRET=dotenv-only-secret\n"
            "SUPERVISOR_INTERVAL=7\n",
            encoding="utf-8",
        )

    def tearDown(self) -> None:
        set_db_path_overrides(None)
        self._tmp.cleanup()

    def _api_environ(self, process_env: dict[str, str]) -> dict[str, str]:
        """os.environ of the supervised API after its own .env loading."""
        api_env = build_api_env(process_env, None)
        with mock.patch.dict(os.environ, api_env, clear=True):
            load_dotenv(self.dotenv)  # what Settings.from_env() does
            return dict(os.environ)

    def test_supervisor_resolves_token_from_dotenv_with_environment_first(self) -> None:
        process_env = {"PATH": "x"}
        config_env = load_supervisor_env(process_env, self.dotenv)
        command, connector_env = build_connector(config_env, process_env)
        self.assertEqual(command, ["/opt/cloudflared", "tunnel", "--no-autoupdate", "run"])
        self.assertEqual(connector_env["TUNNEL_TOKEN"], "dotenv-token")
        self.assertNotIn("dotenv-token", " ".join(command))
        # Only the token is taken from .env; other .env secrets stay out of
        # cloudflared's environment.
        self.assertNotIn("TDX_CLIENT_SECRET", connector_env)
        self.assertNotIn("CLOUDFLARED_TUNNEL_TOKEN", connector_env)
        self.assertEqual(parse_args([], config_env).interval, 7.0)

        process_env = {"PATH": "x", "CLOUDFLARED_TUNNEL_TOKEN": "env-token", "SUPERVISOR_INTERVAL": "3"}
        config_env = load_supervisor_env(process_env, self.dotenv)
        _, connector_env = build_connector(config_env, process_env)
        self.assertEqual(connector_env["TUNNEL_TOKEN"], "env-token")
        self.assertEqual(parse_args([], config_env).interval, 3.0)
        self.assertEqual(load_supervisor_env({"PATH": "x"}, self.root / "missing.env"), {"PATH": "x"})

    def test_dotenv_cannot_restore_the_api_token(self) -> None:
        cases = {
            "token only in .env": _environ_without_tunnel_keys(),
            "token in environment and .env": _environ_without_tunnel_keys(CLOUDFLARED_TUNNEL_TOKEN="env-token"),
        }
        for name, process_env in cases.items():
            with self.subTest(name):
                environ = self._api_environ(process_env)
                self.assertEqual(environ["CLOUDFLARED_TUNNEL_TOKEN"], "")
                self.assertEqual(environ[SUPERVISED_ENV_VAR], "1")
                self.assertEqual(environ["TDX_CLIENT_SECRET"], "dotenv-only-secret")  # .env still loads
                with mock.patch.dict(os.environ, environ, clear=True):
                    self.assertIsNone(app_main._embedded_tunnel_token())

    def test_supervised_flag_alone_disables_the_embedded_tunnel(self) -> None:
        for flag in ("1", "true", "YES", " on "):
            with self.subTest(flag=flag), mock.patch.dict(
                os.environ, _environ_without_tunnel_keys(CLOUDFLARED_TUNNEL_TOKEN="tok", **{SUPERVISED_ENV_VAR: flag}), clear=True
            ):
                self.assertIsNone(app_main._embedded_tunnel_token())
        for flag in (None, "", "0", "false"):
            extra = {} if flag is None else {SUPERVISED_ENV_VAR: flag}
            with self.subTest(flag=flag), mock.patch.dict(
                os.environ, _environ_without_tunnel_keys(CLOUDFLARED_TUNNEL_TOKEN="tok", **extra), clear=True
            ):
                self.assertEqual(app_main._embedded_tunnel_token(), "tok")

    def _run_lifespan(self, environ: dict[str, str]) -> tuple[mock.AsyncMock, object]:
        settings = make_settings(self.root)
        api = app_main.create_app(settings, cluster_config=primary_config(self.root))
        with mock.patch.dict(os.environ, environ, clear=True), mock.patch(
            "app.main._start_tunnel", new_callable=mock.AsyncMock
        ) as start_tunnel, mock.patch("app.main._reconcile_database_versions"), TestClient(api) as client:
            self.assertEqual(client.get("/health/live").status_code, 200)
            return start_tunnel, api.state.tunnel_task

    def test_supervised_api_lifespan_never_starts_embedded_tunnel(self) -> None:
        cases = {
            "token only in .env": _environ_without_tunnel_keys(),
            "token in environment and .env": _environ_without_tunnel_keys(CLOUDFLARED_TUNNEL_TOKEN="env-token"),
        }
        for name, process_env in cases.items():
            with self.subTest(name):
                start_tunnel, tunnel_task = self._run_lifespan(self._api_environ(process_env))
                start_tunnel.assert_not_called()
                self.assertIsNone(tunnel_task)

    def test_unsupervised_api_still_starts_embedded_tunnel_from_dotenv(self) -> None:
        # Control: single-process deployments keep the embedded connector.
        with mock.patch.dict(os.environ, _environ_without_tunnel_keys(), clear=True):
            load_dotenv(self.dotenv)
            environ = dict(os.environ)
        start_tunnel, tunnel_task = self._run_lifespan(environ)
        start_tunnel.assert_called_once()
        self.assertEqual(start_tunnel.call_args.args[1], "dotenv-token")
        self.assertIsNotNone(tunnel_task)


if __name__ == "__main__":
    unittest.main()
