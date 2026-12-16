"""End-to-end integration tests for threaded (V1) and asyncio (V3) TCP servers.

Covers:
- Full client lifecycle on both servers (threaded vs async behavioral parity)
- SIGKILL server crash recovery with zero lost acknowledged answers
- Overload protections: global MAX_CONNECTIONS, per-IP limits, Slowloris timeouts, rate limiting
"""

import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import unittest

from app.protocol import encode_message, receive_message, send_message


def _free_port():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _wait_for_port(host, port, timeout=5.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with socket.create_connection((host, port), timeout=0.3):
                return
        except OSError:
            time.sleep(0.05)
    raise TimeoutError(f"Server on {host}:{port} did not become ready within {timeout}s")


def _spawn_server(module, port, db_path, extra_env=None):
    env = os.environ.copy()
    env["EXAM_DB_FILE"] = db_path
    env["EXAM_HOST"] = "127.0.0.1"
    if "threaded" in module:
        env["EXAM_THREADED_PORT"] = str(port)
    else:
        env["EXAM_ASYNC_PORT"] = str(port)
    if extra_env:
        env.update({k: str(v) for k, v in extra_env.items()})
    proc = subprocess.Popen(
        [sys.executable, "-m", module],
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    _wait_for_port("127.0.0.1", port)
    return proc


def _stop_proc(proc):
    if proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=4.0)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=2.0)
    if proc.stdout:
        proc.stdout.close()
    if proc.stderr:
        proc.stderr.close()


class TestServersE2E(unittest.TestCase):
    def setUp(self):
        self.tmpdir = tempfile.mkdtemp(prefix="exam_e2e_")

    def tearDown(self):
        shutil.rmtree(self.tmpdir, ignore_errors=True)

    def _run_exam_lifecycle(self, port, username):
        with socket.create_connection(("127.0.0.1", port), timeout=5.0) as sock:
            send_message(sock, {"type": "LOGIN", "username": username, "client_seq": 1})
            login_ack = receive_message(sock)
            self.assertEqual(login_ack["type"], "ACK")
            self.assertEqual(login_ack["action"], "LOGIN")
            sid = login_ack["session_id"]

            send_message(sock, {"type": "GET_PAPER", "session_id": sid, "client_seq": 2})
            paper_ack = receive_message(sock)
            self.assertEqual(paper_ack["action"], "GET_PAPER")
            self.assertGreaterEqual(len(paper_ack["paper"]), 2)

            send_message(
                sock,
                {"type": "SAVE", "session_id": sid, "question_id": "Q1", "answer": "B", "client_seq": 3},
            )
            save1 = receive_message(sock)
            self.assertTrue(save1["saved"])

            # Stale seq must be rejected
            send_message(
                sock,
                {"type": "SAVE", "session_id": sid, "question_id": "Q1", "answer": "A", "client_seq": 1},
            )
            stale = receive_message(sock)
            self.assertFalse(stale["saved"])
            self.assertEqual(stale["answer"], "B")

            send_message(sock, {"type": "HEARTBEAT", "session_id": sid, "client_seq": 4})
            hb = receive_message(sock)
            self.assertEqual(hb["action"], "HEARTBEAT")
            self.assertEqual(hb["client_seq"], 4)

        # Disconnect and reconnect on a new TCP connection -> RESUME -> SUBMIT
        with socket.create_connection(("127.0.0.1", port), timeout=5.0) as sock:
            send_message(sock, {"type": "RESUME", "session_id": sid, "client_seq": 5})
            resumed = receive_message(sock)
            self.assertEqual(resumed["answers"], [{"question_id": "Q1", "answer": "B", "client_seq": 3}])
            self.assertFalse(resumed["submitted"])

            send_message(sock, {"type": "SUBMIT", "session_id": sid, "client_seq": 6})
            sub1 = receive_message(sock)
            self.assertTrue(sub1["submitted"])
            self.assertFalse(sub1["already_submitted"])

            send_message(sock, {"type": "SUBMIT", "session_id": sid, "client_seq": 7})
            sub2 = receive_message(sock)
            self.assertTrue(sub2["already_submitted"])

            send_message(
                sock,
                {"type": "SAVE", "session_id": sid, "question_id": "Q2", "answer": "C", "client_seq": 8},
            )
            err = receive_message(sock)
            self.assertEqual(err["type"], "ERROR")
            return {
                "paper_len": len(paper_ack["paper"]),
                "answers": resumed["answers"],
                "sub1_submitted": sub1["submitted"],
                "sub2_already": sub2["already_submitted"],
                "post_submit_type": err["type"],
            }

    def test_threaded_and_async_consistency(self):
        p_thread = _free_port()
        p_async = _free_port()
        db_t = os.path.join(self.tmpdir, "threaded.db")
        db_a = os.path.join(self.tmpdir, "async.db")

        proc_t = _spawn_server("app.server_threaded", p_thread, db_t)
        proc_a = _spawn_server("app.server_async", p_async, db_a)
        try:
            res_t = self._run_exam_lifecycle(p_thread, "parity_student")
            res_a = self._run_exam_lifecycle(p_async, "parity_student")
            self.assertEqual(res_t, res_a)
        finally:
            _stop_proc(proc_t)
            _stop_proc(proc_a)

    def test_sigkill_crash_recovery_zero_lost_answers(self):
        for module in ("app.server_threaded", "app.server_async"):
            with self.subTest(server=module):
                port = _free_port()
                db = os.path.join(self.tmpdir, f"crash_{module.split('.')[-1]}.db")
                proc = _spawn_server(module, port, db)
                saved_expected = []
                try:
                    with socket.create_connection(("127.0.0.1", port), timeout=5.0) as sock:
                        send_message(sock, {"type": "LOGIN", "username": "crash_student"})
                        sid = receive_message(sock)["session_id"]

                        for idx in range(1, 11):
                            qid = f"Q{idx}"
                            ans = f"choice_{idx}"
                            send_message(
                                sock,
                                {
                                    "type": "SAVE",
                                    "session_id": sid,
                                    "question_id": qid,
                                    "answer": ans,
                                    "client_seq": idx,
                                },
                            )
                            ack = receive_message(sock)
                            self.assertTrue(ack["saved"])
                            saved_expected.append((qid, ans, idx))

                    # Hard SIGKILL crash!
                    proc.kill()
                    proc.wait(timeout=3.0)
                finally:
                    if proc.stdout:
                        proc.stdout.close()
                    if proc.stderr:
                        proc.stderr.close()

                # Restart server on the exact same DB & WAL files
                port2 = _free_port()
                proc2 = _spawn_server(module, port2, db)
                try:
                    with socket.create_connection(("127.0.0.1", port2), timeout=5.0) as sock:
                        send_message(
                            sock,
                            {"type": "LOGIN", "username": "crash_student", "session_id": sid},
                        )
                        login_ack = receive_message(sock)
                        self.assertTrue(login_ack["resumed"])

                        send_message(sock, {"type": "RESUME", "session_id": sid})
                        resumed = receive_message(sock)
                        recovered = {
                            (a["question_id"], a["answer"], a["client_seq"])
                            for a in resumed["answers"]
                        }
                        self.assertEqual(recovered, set(saved_expected))
                finally:
                    _stop_proc(proc2)

    def test_overload_connection_limits_and_slowloris_and_rate_limit(self):
        for module in ("app.server_threaded", "app.server_async"):
            with self.subTest(server=module):
                port = _free_port()
                db = os.path.join(self.tmpdir, f"overload_{module.split('.')[-1]}.db")
                proc = _spawn_server(
                    module,
                    port,
                    db,
                    extra_env={
                        "MAX_CONNECTIONS": 3,
                        "EXAM_MAX_CONNS_PER_IP": 2,
                        "EXAM_READ_TIMEOUT": 0.3,
                        "EXAM_IDLE_TIMEOUT": 2.0,
                        "EXAM_RATE_LIMIT_RPS": 2.0,
                        "EXAM_RATE_LIMIT_BURST": 3.0,
                    },
                )
                sockets = []
                try:
                    # Allow _wait_for_port probe connection to finish closing cleanly.
                    time.sleep(0.05)
                    # Open 2 allowed connections from 127.0.0.1 and confirm both are admitted
                    s1 = socket.create_connection(("127.0.0.1", port), timeout=2.0)
                    s2 = socket.create_connection(("127.0.0.1", port), timeout=2.0)
                    sockets.extend([s1, s2])
                    send_message(s1, {"type": "LOGIN", "username": "u1"})
                    self.assertEqual(receive_message(s1)["type"], "ACK")
                    send_message(s2, {"type": "LOGIN", "username": "u2"})
                    self.assertEqual(receive_message(s2)["type"], "ACK")

                    # 3rd connection from same IP must be rejected/closed immediately
                    s3 = socket.create_connection(("127.0.0.1", port), timeout=2.0)
                    sockets.append(s3)
                    s3.settimeout(1.5)
                    try:
                        send_message(s3, {"type": "LOGIN", "username": "u3"})
                        with self.assertRaises((ConnectionError, OSError)):
                            receive_message(s3)
                    except (ConnectionError, OSError):
                        pass

                    # Rate limiting on s1 (burst=3, rps=2 -> rapid burst triggers ERROR)
                    saw_rate_limit = False
                    for i in range(10):
                        send_message(s1, {"type": "LOGIN", "username": "u1", "client_seq": i})
                        resp = receive_message(s1)
                        if resp["type"] == "ERROR" and "rate limit" in resp["error"].lower():
                            saw_rate_limit = True
                            break
                    self.assertTrue(saw_rate_limit)

                    # Slowloris partial frame on s2 -> server drops s2 after EXAM_READ_TIMEOUT
                    partial = encode_message({"type": "LOGIN", "username": "slow"})[:3]
                    s2.sendall(partial)
                    time.sleep(0.6)
                    with self.assertRaises((ConnectionError, OSError)):
                        receive_message(s2)
                finally:
                    for s in sockets:
                        try:
                            s.close()
                        except OSError:
                            pass
                    _stop_proc(proc)


if __name__ == "__main__":
    unittest.main()
