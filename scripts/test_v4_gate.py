"""Pure parts of the V4 gate: versions, limits, reasons and evidence parsers.
No Hub, network, native host or desktop needed; runs on Linux too."""
from copy import deepcopy
import hashlib
import io
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
from types import SimpleNamespace
import unittest
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))
import v4_checks
from v4_checks import CheckFailed, capture, expect, redact, source_versions, until
from v4_windows import check_receipts, verify_database
from v4_omp import check_startup, check_transcript, Rpc
from v4_owned import check_launch


def in_step(body, limit=30):
    """Run one step in a process of its own, because a failed step ends it."""
    code = f"import sys,time; sys.path.insert(0, {str(Path(__file__).parent)!r})\n" \
           f"from v4_checks import *\nwith step('demo', {limit}):\n    {body}\nprint('went on')"
    return subprocess.run([sys.executable, "-I", "-S", "-B", "-c", code], capture_output=True, text=True, timeout=30,
                          env=dict(os.environ, GITHUB_ACTIONS="true"))


class ReportingTests(unittest.TestCase):
    def test_versions_come_from_this_checkout_and_must_be_unambiguous(self):
        self.assertTrue(all(version > 0 for version in source_versions()))
        for text, count in (("", 0), ("pub const SCHEMA_VERSION: u32 = 6;\n" * 2, 2)):
            with tempfile.TemporaryDirectory() as root, mock.patch.object(v4_checks, "REPO", Path(root)):
                (Path(root) / "a.rs").write_text(text)
                with self.assertRaisesRegex(CheckFailed, f"a.rs: found {count} matches"):
                    v4_checks.constant("a.rs", r"^pub const SCHEMA_VERSION: u32 = (\d+);")

    def test_a_step_ends_at_its_limit_and_names_itself(self):
        started = time.monotonic()
        result = in_step("time.sleep(25)", limit=1)
        self.assertLess(time.monotonic() - started, 15)
        self.assertEqual(result.returncode, v4_checks.REPORTED)
        self.assertRegex(result.stdout, r'(?m)^GATE FAILED: step "demo" failed after \d\.\d s: stuck, over its 1 s limit')
        self.assertRegex(result.stdout, r'(?m)^::error title=Upgrade gate::step "demo" failed')
        self.assertIn("most recent call first", result.stderr)
        self.assertNotIn("went on", result.stdout)

    def test_a_failed_step_gives_the_cause_on_one_line_without_secrets(self):
        secret = "0123456789abcdef" * 2
        for body, cause in (("require(False, 'no\\nreceipt ' + '0123456789abcdef' * 2)", "no receipt <hex>"),
                            ("{}['gone']", "KeyError: 'gone'")):
            result = in_step(body)
            self.assertEqual(result.returncode, v4_checks.REPORTED)
            self.assertRegex(result.stdout, r'(?m)^GATE FAILED: step "demo" failed after 0\.\d s: ' + cause + "$")
            self.assertNotIn(secret, result.stdout + result.stderr)
        self.assertRegex(in_step("pass").stdout, r"^ok +0\.\d s  demo\nwent on")

    def test_a_mismatch_names_each_part_with_both_values(self):
        with self.assertRaises(CheckFailed) as failure:
            expect("Hub", {"schema": 5, "protocol": 4, "on": 1, "sha256": "a" * 64, "admin_token": "private"},
                   {"schema": 6, "protocol": 4, "on": True, "sha256": "b" * 64, "pid": 7}, exact=True)
        self.assertEqual(str(failure.exception), 'Hub: schema is 5 (expected 6); on is 1 (expected true); '
                         "sha256 is aaaaaaaa... (expected bbbbbbbb...); pid is missing (expected 7); admin_token is unexpected")
        expect("Hub", {"schema": 6, "other": 1}, {"schema": 6})

    def test_credentials_and_long_hex_are_masked(self):
        text = redact("Bearer abc.def token=xyz 8c2f1f0e-1111-4222-8333-123456789abc " + "ab" * 32 + " port 5002")
        self.assertEqual(text, "Bearer <masked> token=<masked> <hex> <hex> port 5002")

    def test_polling_reports_the_last_observation(self):
        with self.assertRaisesRegex(CheckFailed, "1 of 2 within 0 s"):
            until(lambda: False, lambda: "1 of 2", timeout=0)

    def test_capture_is_bounded_and_says_who_holds_the_output(self):
        def python(code, **limits):
            return capture([sys.executable, "-c", code], **limits)
        self.assertEqual(python("import sys; print('out', end=''); print('err', end='', file=sys.stderr); sys.exit(4)"),
                         (4, b"out", b"err"))
        with self.assertRaisesRegex(CheckFailed, "did not exit within 2 s; stderr ends: why"):
            python("import sys,time; print('why', file=sys.stderr, flush=True); time.sleep(30)", limit=2)
        with self.assertRaisesRegex(CheckFailed, "exited with code 0, but 1 s later a process it started still holds"):
            python("import subprocess,sys; subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(8)'],"
                   " close_fds=False)", grace=1)


class EvidenceTests(unittest.TestCase):
    def setUp(self):
        self.r = {"mid": "m", "conv": "c", "marker": "m-a-r-k"}
        self.accepted = {"actorId": "a", "actorType": "client", "messageId": "m", "conversationId": "c",
                         "state": "accepted", "attemptCount": 1}
        self.native = dict(self.accepted, state="native_inserted", _oabNativeInsertionV4={
            "nativeEntryId": "entry-1", "nativeSessionId": "s"})
        digest = hashlib.sha256(b'["profile","identity","a","s","c","m",1,99,"anchor"]').hexdigest()
        self.details = {"oabAnchor": "anchor", "oabDeliveryKey": "m:1", "oabOrigin": digest}
        self.row = {"role": "custom", "customType": "open-agent-bridge", "content": "m-a-r-k",
                    "details": self.details}

    def test_opaque_or_missing_launches_cannot_be_reported_as_zero(self):
        host = "omp-windows-x64.exe"
        check_launch([host, host], 2)
        for images, count in (([host], 2), ([], 0), ([host, "powershell.exe"], 2),
                              ([host, "oab.exe"], 2), ([host, "pwsh.exe"], 2)):
            with self.assertRaises(AssertionError):
                check_launch(images, count)

    def test_startup_reads_exactly_one_bounded_diagnostic_and_enforces_budget(self):
        def read(data):
            rpc = Rpc.__new__(Rpc)
            rpc.name, rpc.failed, rpc.startup_ms, rpc.trace = "omp", None, None, threading.Event()
            rpc.process = SimpleNamespace(stderr=io.BytesIO(data))
            rpc.trace_startup()
            return rpc
        line = b"OAB_V4_OMP_REGISTER_MS=1999\r\n"
        sample = read(b"noise\n" + (b"z" * 12288) + line + line)
        sample.verify_startup()
        self.assertEqual(sample.startup_ms, 1999)
        for invalid in (line * 2, b"OAB_V4_OMP_REGISTER_MS=2000\n"):
            with self.assertRaises(AssertionError):
                read(invalid).verify_startup()
        self.assertFalse(read(b"prefix: " + line).trace.is_set())
        check_startup([213, 99])
        with self.assertRaisesRegex(CheckFailed, "took 100 and 101 ms"):
            check_startup([100, 101])

    def test_acceptance_is_not_native_insertion(self):
        self.assertTrue(check_receipts([self.accepted], self.r, "a", False))
        self.assertFalse(check_receipts([self.accepted], self.r, "a", True))
        self.assertFalse(check_receipts([self.native], self.r, "a", True))
        self.assertTrue(check_receipts([self.accepted, self.native], self.r, "a", True))

    def test_wrong_generation_actor_and_outcomes_rejected(self):
        for changes in [{"actorId": "other"}, {"actorType": "bridge"}, {"attemptCount": 2},
                        {"state": "unknown"}, {"state": "failed"}, {"state": "answered"},
                        {"state": "displayed_to_client"}, {"conversationId": "elsewhere"}, {"messageId": "old"}]:
            with self.subTest(changes=changes), self.assertRaises(AssertionError):
                check_receipts([self.accepted, dict(self.native, **changes)], self.r, "a", True)
        with self.assertRaises(AssertionError):
            check_receipts([self.accepted, self.native, self.native], self.r, "a", True)

    def test_content_and_delivery_key_must_match_once_in_the_real_role(self):
        self.assertFalse(check_transcript([], [self.r], []))
        self.assertEqual(check_transcript([self.row], [self.r], []), {"m": self.details})
        for rows in [[self.row, self.row], [dict(self.row, role="assistant")],
                     [self.row, {"content": "foreign"}],
                     [dict(self.row, details=dict(self.details, oabDeliveryKey="m:2"))]]:
            with self.subTest(rows=rows), self.assertRaises(AssertionError):
                check_transcript(rows, [self.r], ["foreign"])

    def test_original_epoch_correlates_transcript_and_private_proof(self):
        db = sqlite3.connect(":memory:")
        self.addCleanup(db.close)
        db.executescript("""
           PRAGMA user_version=6;
           CREATE TABLE oab_delivery_bindings (message_id,conversation_id,attempt,actor_id,identity,session_id,session_epoch);
           INSERT INTO oab_delivery_bindings VALUES ('m','c',1,'a','identity','s','99');
           CREATE TABLE channel_messages(message_id); INSERT INTO channel_messages VALUES ('m');
           CREATE TABLE channel_acks(message_id,payload_json);
        """)
        for ack in (self.accepted, self.native):
            db.execute("INSERT INTO channel_acks VALUES ('m',?)", (json.dumps(ack),))
        slot = SimpleNamespace(sid="s", aid="a", records=[self.r], details={"m": deepcopy(self.details)})
        verify_database(db, "profile", "identity", [slot], 6)
        with self.assertRaisesRegex(AssertionError, r"database: schema is 6 \(expected 7\)"):
            verify_database(db, "profile", "identity", [slot], 7)
        db.execute("UPDATE oab_delivery_bindings SET session_epoch='100'")
        with self.assertRaises(AssertionError):
            verify_database(db, "profile", "identity", [slot], 6)
        db.execute("UPDATE oab_delivery_bindings SET session_epoch='99'")
        db.execute("UPDATE channel_acks SET payload_json=replace(payload_json,'\"s\"','\"other\"')")
        with self.assertRaises(AssertionError):
            verify_database(db, "profile", "identity", [slot], 6)


if __name__ == "__main__":
    unittest.main(warnings="ignore")  # a held pipe is left open on purpose
