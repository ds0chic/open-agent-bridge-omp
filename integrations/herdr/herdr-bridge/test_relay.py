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
from unittest.mock import patch
import threading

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


class PowershellTests(unittest.TestCase):
    def test_absolute_powershell_runs_without_path(self):
        env = {k: v for k, v in os.environ.items() if k.upper() != "PATH"}
        result = subprocess.run([relay.POWERSHELL, "-NoProfile", "-NonInteractive", "-Command", "exit 7"],
                                env=env, capture_output=True)
        self.assertEqual(result.returncode, 7)
        self.assertTrue(os.path.isabs(relay.POWERSHELL))


if __name__ == "__main__":
    unittest.main()
