"""Regression tests for the relay's core ownership.

The relay follows this session's authoritative serve PID, independent of whether
the binary is named hc or herdr-core. Frontend and holder processes must never
be mistaken for serve; planned core replacement must keep relay children alive.

Run: python -m unittest test_relay -v
"""
import os
import socket
import subprocess
import sys
import unittest
from unittest.mock import MagicMock, mock_open, patch
import threading

# Never read a developer's live relay.json when running the suite.
with patch("builtins.open", mock_open(read_data='{"vps":"example.invalid","oab":"fixtures/oab-server.exe","oabPort":52371,"profile":"dev"}')):
    import relay


def free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


CORE = r"C:\Users\Colby\AppData\Local\Programs\herdr-core\herdr-core.exe"


class CoreSelectionTests(unittest.TestCase):
    def test_serve_wins_over_frontend_connect_and_hold(self):
        rows = [
            (45444, f'"{CORE}" connect'),
            (4892, f'"{CORE}" hold --socket \\\\.\\pipe\\herdr-core-holder.sock'),
            (29912, f'"{CORE}" serve'),
        ]
        self.assertEqual(relay.choose_core(rows), 29912)

    def test_serve_without_quotes(self):
        rows = [(7, CORE + " serve")]
        self.assertEqual(relay.choose_core(rows), 7)

    def test_serve_with_extra_arguments(self):
        rows = [(8, f'"{CORE}" serve --port 1')]
        self.assertEqual(relay.choose_core(rows), 8)

    def test_no_core_when_only_frontend_children_exist(self):
        rows = [
            (45444, f'"{CORE}" connect'),
            (4892, f'"{CORE}" hold --socket \\\\.\\pipe\\herdr-core-holder.sock'),
        ]
        self.assertIsNone(relay.choose_core(rows))

    def test_empty_process_list(self):
        self.assertIsNone(relay.choose_core([]))

    def test_hc_serve_and_quoted_paths_are_supported(self):
        for command in [r'C:\core\hc.exe serve', r'"C:\Program Files\Herdr\hc.exe" serve',
                        r'"C:\Program Files\Herdr\herdr-core.exe" serve']:
            with self.subTest(command=command):
                self.assertEqual(relay.choose_core([(17, command)]), 17)

    def test_connect_attach_and_embedded_commands_are_not_serve(self):
        for command in [r'C:\core\hc.exe connect', r'C:\core\hc.exe attach t1',
                        r'C:\core\hc.exe hold', r'C:\core\not-hc.exe serve',
                        r'python.exe -c "herdr-core.exe serve"', r'C:\core\hc.exe server status',
                        r'python.exe -c C:\core\hc.exe serve']:
            with self.subTest(command=command):
                self.assertIsNone(relay.choose_core([(17, command)]))

    def test_multiple_serve_processes_are_ambiguous_in_either_order(self):
        rows = [(11, CORE + ' serve'), (22, r'C:\core\hc.exe serve')]
        self.assertIsNone(relay.choose_core(rows))
        self.assertIsNone(relay.choose_core(list(reversed(rows))))


class CoreStatusTests(unittest.TestCase):
    def test_authoritative_pid_wins_over_multiple_process_candidates(self):
        result = subprocess.CompletedProcess([], 0, '{"pid":22,"version":"0.1.21"}', '')
        with patch.object(relay.subprocess, 'run', return_value=result), \
             patch.object(relay, 'process_rows', return_value=[(11, CORE + ' serve')]):
            self.assertEqual(relay.core_pid(), 22)

    def test_failed_or_invalid_status_uses_only_unambiguous_serve(self):
        for result in [subprocess.CompletedProcess([], 1, '{"pid":99}', ''),
                       subprocess.CompletedProcess([], 0, 'not json', ''),
                       subprocess.CompletedProcess([], 0, '{"pid":true}', ''),
                       subprocess.CompletedProcess([], 0, '{"pid":0}', ''),
                       subprocess.CompletedProcess([], 0, '{"pid":"22"}', '')]:
            with self.subTest(result=result), \
                 patch.object(relay.subprocess, 'run', return_value=result), \
                 patch.object(relay, 'process_rows', return_value=[(22, r'C:\core\hc.exe serve')]):
                self.assertEqual(relay.core_pid(), 22)

    def test_query_timeout_and_ambiguous_fallback_do_not_pick_a_core(self):
        with patch.object(relay.subprocess, 'run', side_effect=subprocess.TimeoutExpired('hc', 1)), \
             patch.object(relay, 'process_rows', return_value=[(11, CORE + ' serve'),
                                                             (22, r'C:\core\hc.exe serve')]):
            self.assertIsNone(relay.core_pid())


class CoreHandoverTests(unittest.TestCase):
    def test_replacement_is_followed_without_stopping_relay_children(self):
        self.assertTrue(callable(getattr(relay, 'follow_core', None)), 'missing core handover loop')
        event = threading.Event()
        waited = []

        def exited(pid):
            waited.append(pid)
            if pid == 22:
                self.assertFalse(event.is_set(), 'relay stopped during core handover')
                event.set()

        with patch.object(relay, 'stopping', event), patch.object(relay, 'wait_pid', side_effect=exited), \
             patch.object(relay, 'core_pid', side_effect=[None, 11, 22]), \
             patch.object(relay, 'log'), patch.object(event, 'wait', return_value=False):
            relay.follow_core(11)
        self.assertEqual(waited, [11, 22])

    def test_no_replacement_exits_within_handover_deadline(self):
        self.assertTrue(callable(getattr(relay, 'follow_core', None)), 'missing core handover loop')
        clock = [0.0]
        event = threading.Event()
        logs = []

        def advance(seconds):
            clock[0] += seconds
            return False

        with patch.object(relay, 'stopping', event), patch.object(relay, 'wait_pid'), \
             patch.object(relay, 'core_pid', return_value=None), \
             patch.object(relay, 'CORE_HANDOVER_TIMEOUT', 1), \
             patch.object(relay.time, 'monotonic', side_effect=lambda: clock[0]), \
             patch.object(event, 'wait', side_effect=advance), patch.object(relay, 'log', side_effect=logs.append):
            relay.follow_core(11)
        self.assertGreaterEqual(clock[0], 1)
        self.assertLessEqual(clock[0], 1.01)
        self.assertFalse(event.is_set())
        self.assertTrue(any('timeout' in line for line in logs), logs)


class StartupTests(unittest.TestCase):
    def test_relay_does_not_start_without_a_serve_core(self):
        port = free_port()
        saved = (relay.STATUS_PORT, relay.core_pid, relay.log, sys.argv)
        logs = []
        relay.STATUS_PORT = port
        relay.core_pid = lambda: None
        relay.log = logs.append
        sys.argv = ["relay.py"]
        try:
            relay.main()
        finally:
            relay.STATUS_PORT, relay.core_pid, relay.log, sys.argv = saved
        with self.assertRaises(OSError):
            socket.create_connection(("127.0.0.1", port), 0.2).close()
        self.assertTrue(any("serve" in line for line in logs), logs)


class ParseRowsTests(unittest.TestCase):
    SINGLE = '{"ProcessId":29912,"CommandLine":"C:\\\\herdr-core\\\\herdr-core.exe serve"}'

    def test_single_row_object(self):
        self.assertEqual(relay.parse_rows(self.SINGLE), [(29912, r"C:\herdr-core\herdr-core.exe serve")])

    def test_array_of_rows(self):
        text = ('[{"ProcessId":29912,"CommandLine":"C:\\\\herdr-core\\\\herdr-core.exe serve"},'
                '{"ProcessId":45444,"CommandLine":null}]')
        self.assertEqual(relay.parse_rows(text)[0][0], 29912)
        self.assertEqual(relay.parse_rows(text)[1], (45444, ""))

    def test_no_output(self):
        self.assertEqual(relay.parse_rows("  \n"), [])

    def test_null_command_line_is_not_a_core(self):
        rows = relay.parse_rows('[{"ProcessId":1,"CommandLine":null}]')
        self.assertIsNone(relay.choose_core(rows))


class DetachTests(unittest.TestCase):
    def test_detach_is_a_noop_when_a_relay_answers(self):
        srv = socket.socket()
        srv.bind(("127.0.0.1", 0))
        srv.listen()
        calls = []
        saved = (relay.STATUS_PORT, relay.core_pid, relay.spawn_outside, sys.argv)
        relay.STATUS_PORT = srv.getsockname()[1]
        relay.core_pid = lambda: calls.append("core")
        relay.spawn_outside = lambda: calls.append("spawn") or True
        sys.argv = ["relay.py", "--detach"]
        try:
            relay.main()
        finally:
            relay.STATUS_PORT, relay.core_pid, relay.spawn_outside, sys.argv = saved
            srv.close()
        self.assertEqual(calls, [])

    def test_detach_does_not_start_a_copy_without_a_serve_core(self):
        calls = []
        saved = (relay.STATUS_PORT, relay.core_pid, relay.spawn_outside, sys.argv)
        relay.STATUS_PORT = free_port()
        relay.core_pid = lambda: None
        relay.spawn_outside = lambda: calls.append("spawn") or True
        sys.argv = ["relay.py", "--detach"]
        try:
            relay.main()
        finally:
            relay.STATUS_PORT, relay.core_pid, relay.spawn_outside, sys.argv = saved
        self.assertEqual(calls, [])


class RegistryTests(unittest.TestCase):
    def test_nondefault_never_inherits_default_port(self):
        self.assertEqual(relay.registry_endpoint({}), ("default", 4999))
        self.assertEqual(relay.registry_endpoint({"port": 52371, "profile": "DEV"}), ("dev", 52371))
        for cfg in [{"profile": "dev"}, {"oabPort": True}, {"port": "4999"}, {"port": 0},
                    {"port": 65536}, {"port": 52371, "oabPort": 4999}, {"profile": "../x"}, {"profile": "CON"}]:
            with self.assertRaises(ValueError):
                relay.registry_endpoint(cfg)

    def test_health_goes_direct_and_checks_profile(self):
        import io
        import urllib.request
        self.assertFalse(any(isinstance(h, urllib.request.ProxyHandler) for h in relay.LOCAL_HTTP.handlers))
        ok = b'{"product":"open-agent-bridge","protocolMajor":2,"status":"ok","hub":{"protocol":4,"profile":"dev","port":52371}}'
        with patch.object(relay.LOCAL_HTTP, "open", side_effect=[io.BytesIO(ok), io.BytesIO(ok.replace(b"dev", b"wrong"))]) as op:
            relay.registry_health()
            request = op.call_args.args[0]
            self.assertEqual(request.full_url, "http://127.0.0.1:52371/health")
            self.assertEqual(request.get_header("X-oab-profile"), "dev")
            self.assertEqual(op.call_args.kwargs["timeout"], 2)
            with self.assertRaisesRegex(ValueError, "profile"):
                relay.registry_health()

    def test_direct_health_over_a_real_loopback_socket_with_proxy_enabled(self):
        from http.server import BaseHTTPRequestHandler, HTTPServer
        import json

        seen = []

        class Stub(BaseHTTPRequestHandler):
            def do_GET(self):
                seen.append((self.path, self.headers.get("X-OAB-Profile")))
                data = json.dumps({"product": "open-agent-bridge", "protocolMajor": 2,
                                   "status": "ok", "hub": {"protocol": 4, "profile": "dev",
                                   "port": self.server.server_port}}).encode()
                self.send_response(200)
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def log_message(self, *args):
                pass

        with HTTPServer(("127.0.0.1", 0), Stub) as server:
            server.timeout = 3
            thread = threading.Thread(target=server.handle_request, daemon=True)
            thread.start()
            with patch.object(relay, "REGISTRY_PORT", server.server_port), patch.dict(os.environ, {
                    "HTTP_PROXY": "http://127.0.0.1:10808", "http_proxy": "http://127.0.0.1:10808",
                    "NO_PROXY": "", "no_proxy": ""}):
                relay.registry_health()
            thread.join(timeout=4)
            self.assertFalse(thread.is_alive())
        self.assertEqual(seen, [("/health", "dev")])

    def test_busy_or_foreign_hub_never_spawns(self):
        for error in [ValueError("profile mismatch"), TimeoutError(), relay.urllib.error.HTTPError(
                "http://127.0.0.1:52371/health", 503, "draining", {}, None)]:
            with patch.object(relay, "registry_health", side_effect=error), patch.object(relay, "log"), \
                 patch.object(relay.subprocess, "run") as run:
                relay.ensure_registry()
                run.assert_not_called()

    def test_busy_transport_is_left_to_its_owner(self):
        with socket.socket() as occupied:
            occupied.bind(("127.0.0.1", 0))
            occupied.listen()
            with patch.object(relay, "BRIDGE_PORT", occupied.getsockname()[1]), \
                    patch.object(relay.subprocess, "run") as run:
                self.assertFalse(relay.bridge_port_free())
                run.assert_not_called()

    def test_window_job_never_becomes_a_hub_owner(self):
        refused = relay.urllib.error.URLError(ConnectionRefusedError())
        with patch.object(relay, "registry_health", side_effect=refused), patch.object(relay, "log"), \
                patch.object(relay, "in_job", return_value=True), patch.object(relay.subprocess, "run") as run:
            relay.ensure_registry()
            run.assert_not_called()

    def test_refusal_calls_cli_once_and_rechecks(self):
        refused = relay.urllib.error.URLError(ConnectionRefusedError())
        with patch.object(relay, "registry_health", side_effect=[refused, None]) as health, \
             patch.object(relay, "in_job", return_value=False), \
             patch("builtins.open", mock_open()), patch.object(relay.os.path, "isfile", return_value=True), \
             patch.dict(os.environ, {"OAB_PORT": "4999", "OAB_DB": "wrong"}), \
             patch.object(relay.subprocess, "run", return_value=MagicMock(returncode=0)) as run:
            relay.ensure_registry()
            self.assertEqual(health.call_count, 2)
            self.assertEqual(run.call_count, 1)
            args = run.call_args.args[0]
            self.assertEqual(os.path.basename(args[0]), "oab.exe")
            self.assertEqual(args[1:], ["up", "--profile", "dev", "--port", "52371", "--no-migrate"])
            self.assertNotIn("OAB_DB", run.call_args.kwargs["env"])
            self.assertNotIn("OAB_PORT", run.call_args.kwargs["env"])


@unittest.skipUnless(os.name == "nt", "Windows PowerShell only")
class PowershellTests(unittest.TestCase):
    def test_absolute_powershell_runs_without_path(self):
        env = {k: v for k, v in os.environ.items() if k.upper() != "PATH"}
        result = subprocess.run([relay.POWERSHELL, "-NoProfile", "-NonInteractive", "-Command", "exit 7"],
                                env=env, capture_output=True)
        self.assertEqual(result.returncode, 7)
        self.assertTrue(os.path.isabs(relay.POWERSHELL))


if __name__ == "__main__":
    unittest.main()
