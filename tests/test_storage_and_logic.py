"""Unit & concurrency tests for SQLite WAL durability and application logic."""

from concurrent.futures import ThreadPoolExecutor
import os
import shutil
import tempfile
import time
import unittest

from app import common, storage


class TestStorageAndLogic(unittest.TestCase):
    def setUp(self):
        self.tmpdir = tempfile.mkdtemp(prefix="exam_test_")
        self.db_path = os.path.join(self.tmpdir, "test_exam.db")
        storage.initialize_database(self.db_path)

    def tearDown(self):
        storage.close_storage()
        shutil.rmtree(self.tmpdir, ignore_errors=True)

    def test_login_and_reconnect_and_unauthorized_hijack(self):
        res1 = common.handle_request({"type": "LOGIN", "username": "alice", "client_seq": 1})
        self.assertEqual(res1["type"], "ACK")
        self.assertEqual(res1["action"], "LOGIN")
        self.assertFalse(res1["resumed"])
        self.assertFalse(res1["submitted"])
        self.assertEqual(res1["client_seq"], 1)
        self.assertGreater(res1["remaining_seconds"], 0)
        sid = res1["session_id"]

        # Reconnect with valid session_id
        res2 = common.handle_request(
            {"type": "LOGIN", "username": "alice", "session_id": sid, "client_seq": 2}
        )
        self.assertEqual(res2["type"], "ACK")
        self.assertTrue(res2["resumed"])
        self.assertEqual(res2["session_id"], sid)
        self.assertEqual(res2["client_seq"], 2)

        # Another user trying to reuse alice's session_id must be rejected
        hijack = common.handle_request(
            {"type": "LOGIN", "username": "eve", "session_id": sid}
        )
        self.assertEqual(hijack["type"], "ERROR")
        self.assertIn("belong", hijack["error"].lower())

        # Forged unknown session_id must be rejected
        forged = common.handle_request(
            {"type": "LOGIN", "username": "eve", "session_id": "forged-token-123"}
        )
        self.assertEqual(forged["type"], "ERROR")

    def test_get_paper_and_heartbeat(self):
        login = common.handle_request({"type": "LOGIN", "username": "bob"})
        sid = login["session_id"]

        paper = common.handle_request({"type": "GET_PAPER", "session_id": sid, "client_seq": 3})
        self.assertEqual(paper["type"], "ACK")
        self.assertEqual(paper["action"], "GET_PAPER")
        self.assertEqual(paper["client_seq"], 3)
        self.assertGreaterEqual(len(paper["paper"]), 2)
        self.assertIn("remaining_seconds", paper)

        hb = common.handle_request({"type": "HEARTBEAT", "session_id": sid, "client_seq": 4})
        self.assertEqual(hb["type"], "ACK")
        self.assertEqual(hb["action"], "HEARTBEAT")
        self.assertEqual(hb["client_seq"], 4)
        self.assertIn("remaining_seconds", hb)

    def test_save_duplicate_and_stale_sequence_numbers(self):
        sid = common.handle_request({"type": "LOGIN", "username": "carol"})["session_id"]

        # Initial SAVE seq=1
        s1 = common.handle_request(
            {"type": "SAVE", "session_id": sid, "question_id": "Q1", "answer": "A", "client_seq": 1}
        )
        self.assertEqual(s1["type"], "ACK")
        self.assertTrue(s1["saved"])
        self.assertFalse(s1["duplicate"])
        self.assertEqual(s1["client_seq"], 1)

        # Duplicate SAVE seq=1 with same answer -> idempotent
        s1_dup = common.handle_request(
            {"type": "SAVE", "session_id": sid, "question_id": "Q1", "answer": "A", "client_seq": 1}
        )
        self.assertEqual(s1_dup["type"], "ACK")
        self.assertTrue(s1_dup["saved"])
        self.assertTrue(s1_dup["duplicate"])
        self.assertEqual(s1_dup["answer"], "A")

        # Conflicting SAVE at same seq=1 -> rejected/ignored
        s1_conflict = common.handle_request(
            {"type": "SAVE", "session_id": sid, "question_id": "Q1", "answer": "Z", "client_seq": 1}
        )
        self.assertFalse(s1_conflict["saved"])
        self.assertTrue(s1_conflict["stale"])
        self.assertEqual(s1_conflict["answer"], "A")

        # Newer SAVE seq=5 -> overwrites
        s5 = common.handle_request(
            {"type": "SAVE", "session_id": sid, "question_id": "Q1", "answer": "C", "client_seq": 5}
        )
        self.assertTrue(s5["saved"])
        self.assertEqual(s5["answer"], "C")
        self.assertEqual(s5["client_seq"], 5)

        # Older SAVE seq=3 -> must NOT overwrite seq=5
        s3 = common.handle_request(
            {"type": "SAVE", "session_id": sid, "question_id": "Q1", "answer": "B", "client_seq": 3}
        )
        self.assertFalse(s3["saved"])
        self.assertTrue(s3["stale"])
        self.assertEqual(s3["client_seq"], 5)
        self.assertEqual(s3["answer"], "C")

        resume = common.handle_request({"type": "RESUME", "session_id": sid, "client_seq": 6})
        self.assertEqual(resume["answers"], [{"question_id": "Q1", "answer": "C", "client_seq": 5}])

    def test_submit_idempotency_and_save_after_submit(self):
        sid = common.handle_request({"type": "LOGIN", "username": "dave"})["session_id"]
        common.handle_request(
            {"type": "SAVE", "session_id": sid, "question_id": "Q1", "answer": "D", "client_seq": 1}
        )

        sub1 = common.handle_request({"type": "SUBMIT", "session_id": sid, "client_seq": 2})
        self.assertEqual(sub1["type"], "ACK")
        self.assertEqual(sub1["action"], "SUBMIT")
        self.assertTrue(sub1["submitted"])
        self.assertFalse(sub1["already_submitted"])
        self.assertEqual(sub1["client_seq"], 2)

        # Duplicate SUBMIT -> idempotent
        sub2 = common.handle_request({"type": "SUBMIT", "session_id": sid, "client_seq": 3})
        self.assertEqual(sub2["type"], "ACK")
        self.assertTrue(sub2["submitted"])
        self.assertTrue(sub2["already_submitted"])
        self.assertEqual(sub2["client_seq"], 3)

        # SAVE after SUBMIT -> rejected
        after = common.handle_request(
            {"type": "SAVE", "session_id": sid, "question_id": "Q1", "answer": "A", "client_seq": 4}
        )
        self.assertEqual(after["type"], "ERROR")
        self.assertIn("submitted", after["error"].lower())

        # Answer remains unchanged
        resume = common.handle_request({"type": "RESUME", "session_id": sid})
        self.assertTrue(resume["submitted"])
        self.assertEqual(resume["answers"][0]["answer"], "D")

    def test_invalid_session_and_invalid_messages(self):
        for bad in (
            None,
            "not-a-dict",
            {},
            {"type": "UNKNOWN"},
            {"type": "LOGIN", "username": ""},
            {"type": "SAVE", "session_id": "missing", "question_id": "Q1", "answer": "A", "client_seq": 1},
            {"type": "RESUME", "session_id": "missing"},
            {"type": "SUBMIT", "session_id": "missing"},
            {"type": "HEARTBEAT", "session_id": "missing"},
            {"type": "GET_PAPER", "session_id": "missing"},
        ):
            resp = common.handle_request(bad)
            self.assertEqual(resp["type"], "ERROR", f"Expected ERROR for {bad}, got {resp}")

        sid = common.handle_request({"type": "LOGIN", "username": "frank"})["session_id"]
        for bad_seq in (-1, True, False, "1", 1.5, None):
            resp = common.handle_request(
                {"type": "SAVE", "session_id": sid, "question_id": "Q1", "answer": "A", "client_seq": bad_seq}
            )
            self.assertEqual(resp["type"], "ERROR", f"Expected ERROR for seq={bad_seq!r}")

        # Username mismatch on authenticated action
        mismatch = common.handle_request(
            {"type": "RESUME", "session_id": sid, "username": "attacker"}
        )
        self.assertEqual(mismatch["type"], "ERROR")

    def test_concurrent_logins_and_concurrent_saves(self):
        def do_login(idx):
            return common.handle_request({"type": "LOGIN", "username": f"student_{idx}"})

        with ThreadPoolExecutor(max_workers=32) as pool:
            login_results = list(pool.map(do_login, range(100)))

        sids = [r["session_id"] for r in login_results]
        self.assertTrue(all(r["type"] == "ACK" for r in login_results))
        self.assertEqual(len(set(sids)), 100)

        # Concurrent saves to the SAME (session_id, question_id) with out-of-order seqs
        target_sid = sids[0]
        seqs = list(range(1, 101))
        seqs_shuffled = seqs[::-1]  # reverse order stress test

        def do_save(seq):
            return common.handle_request(
                {
                    "type": "SAVE",
                    "session_id": target_sid,
                    "question_id": "Q1",
                    "answer": f"ans_{seq}",
                    "client_seq": seq,
                }
            )

        with ThreadPoolExecutor(max_workers=20) as pool:
            save_results = list(pool.map(do_save, seqs_shuffled))

        self.assertTrue(all(r["type"] == "ACK" for r in save_results))
        resume = common.handle_request({"type": "RESUME", "session_id": target_sid})
        self.assertEqual(len(resume["answers"]), 1)
        self.assertEqual(resume["answers"][0]["client_seq"], 100)
        self.assertEqual(resume["answers"][0]["answer"], "ans_100")

    def test_database_restart_recovery_and_authoritative_timer(self):
        login = common.handle_request({"type": "LOGIN", "username": "grace"})
        sid = login["session_id"]
        rem1 = login["remaining_seconds"]

        save = common.handle_request(
            {"type": "SAVE", "session_id": sid, "question_id": "Q2", "answer": "B", "client_seq": 10}
        )
        self.assertTrue(save["saved"])

        # Simulate clean DB shutdown & reopen (process restart)
        storage.close_storage()
        time.sleep(1.1)
        storage.initialize_database(self.db_path)

        resumed_login = common.handle_request({"type": "LOGIN", "username": "grace", "session_id": sid})
        self.assertTrue(resumed_login["resumed"])
        self.assertEqual(resumed_login["session_id"], sid)
        # Timer must have continued counting down across restart!
        self.assertLess(resumed_login["remaining_seconds"], rem1)

        resume = common.handle_request({"type": "RESUME", "session_id": sid})
        self.assertEqual(resume["answers"], [{"question_id": "Q2", "answer": "B", "client_seq": 10}])


if __name__ == "__main__":
    unittest.main()
