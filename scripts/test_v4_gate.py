"""Pure evidence-parser tests. No Hub, network, native host or desktop needed."""
from copy import deepcopy
import hashlib
import io
import threading
import json
from pathlib import Path
import sqlite3
import sys
from types import SimpleNamespace
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parent))
from v4_windows import check_receipts, verify_database
from v4_omp import check_transcript, Rpc
from v4_owned import check_launch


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
            rpc.failed, rpc.startup_ms, rpc.trace = False, None, threading.Event()
            rpc.process = SimpleNamespace(stderr=io.BytesIO(data))
            rpc.trace_startup()
            return rpc
        line = b"OAB_V4_OMP_REGISTER_MS=99\r\n"
        sample = read(b"noise\n" + (b"z" * 12288) + line + line)
        sample.verify_startup()
        self.assertEqual(sample.startup_ms, 99)
        for invalid in (line * 2, b"OAB_V4_OMP_REGISTER_MS=100\n"):
            with self.assertRaises(AssertionError):
                read(invalid).verify_startup()
        self.assertFalse(read(b"prefix: " + line).trace.is_set())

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
           PRAGMA user_version=4;
           CREATE TABLE oab_delivery_bindings (message_id,conversation_id,attempt,actor_id,identity,session_id,session_epoch);
           INSERT INTO oab_delivery_bindings VALUES ('m','c',1,'a','identity','s','99');
           CREATE TABLE channel_messages(message_id); INSERT INTO channel_messages VALUES ('m');
           CREATE TABLE channel_acks(message_id,payload_json);
        """)
        for ack in (self.accepted, self.native):
            db.execute("INSERT INTO channel_acks VALUES ('m',?)", (json.dumps(ack),))
        slot = SimpleNamespace(sid="s", aid="a", records=[self.r], details={"m": deepcopy(self.details)})
        verify_database(db, "profile", "identity", [slot])
        db.execute("UPDATE oab_delivery_bindings SET session_epoch='100'")
        with self.assertRaises(AssertionError):
            verify_database(db, "profile", "identity", [slot])
        db.execute("UPDATE oab_delivery_bindings SET session_epoch='99'")
        db.execute("UPDATE channel_acks SET payload_json=replace(payload_json,'\"s\"','\"other\"')")
        with self.assertRaises(AssertionError):
            verify_database(db, "profile", "identity", [slot])


if __name__ == "__main__":
    unittest.main()
