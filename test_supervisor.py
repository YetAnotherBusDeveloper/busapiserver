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

from app.supervisor import Supervisor, build_api_env, build_connector, describe_exit

FAKE_API = textwrap.dedent(
    """
    import ctypes, os, sys, time
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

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
            self.send_response(200 if mode == "ready" else 503)
            self.end_headers()
            self.wfile.write(b"{}")

    ThreadingHTTPServer(("127.0.0.1", port), Handler).serve_forever()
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
        self.supervisor = Supervisor(
            api_command=[sys.executable, str(script), str(port), str(self.mode_file)],
            connector_command=[sys.executable, "-c", FAKE_CONNECTOR],
            ready_url=f"http://127.0.0.1:{port}/health/ready",
            connector_env=dict(os.environ),
            api_env=dict(os.environ),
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
        self.assertNotIn("CLOUDFLARED_TUNNEL_TOKEN", api_env)
        self.assertEqual(api_env["YABUS_SUPERVISOR_STATUS_FILE"], "status.json")
        self.assertEqual(build_connector({"PATH": "x"})[0], None)


if __name__ == "__main__":
    unittest.main()
