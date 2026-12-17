"""Automated experiment runner (E1-E8) saving real JSON/CSV results to logs/experiments/."""

import asyncio
import csv
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time

from loadtest.client import execute_load_test, parse_args, read_nstat, read_sockstat


def wait_port(host, port, timeout=5.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with socket.create_connection((host, port), timeout=0.3):
                return
        except OSError:
            time.sleep(0.05)
    raise TimeoutError(f"Port {port} did not open")


def spawn_server(module, port, db_path, extra_env=None):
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
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    wait_port("127.0.0.1", port)
    time.sleep(0.05)
    return proc


def stop_proc(proc):
    if proc and proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=5.0)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=2.0)


def run_case(label, module, port, cli_args, extra_env=None, proxy_profile=None):
    tmpdir = tempfile.mkdtemp(prefix="exp_")
    db_path = os.path.join(tmpdir, "exp.db")
    proc = None
    proxy_proc = None
    try:
        proc = spawn_server(module, port, db_path, extra_env=extra_env)
        target_port = port
        if proxy_profile:
            proxy_port = port + 100
            proxy_proc = subprocess.Popen(
                [
                    sys.executable,
                    "-m",
                    "loadtest.net_proxy",
                    "--listen-port",
                    str(proxy_port),
                    "--target-port",
                    str(port),
                    "--profile",
                    proxy_profile,
                ],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            wait_port("127.0.0.1", proxy_port)
            target_port = proxy_port

        cfg = parse_args(
            [
                "--host",
                "127.0.0.1",
                "--port",
                str(target_port),
                "--server-pid",
                str(proc.pid),
                *cli_args,
            ]
        )
        res = asyncio.run(execute_load_test(cfg))
        res["experiment_label"] = label
        res["server_model"] = "threaded" if "threaded" in module else "async"
        if proxy_profile:
            res["network_profile"] = proxy_profile
        print(
            f"[{label}] model={res['server_model']} clients={res['clients']} "
            f"ok={res['successful_clients']}/{res['clients']} "
            f"mean={res['overall_latency']['mean_ms']:.1f}ms "
            f"p95={res['overall_latency']['p95_ms']:.1f}ms "
            f"p99={res['overall_latency']['p99_ms']:.1f}ms "
            f"elapsed={res['total_elapsed_s']:.2f}s"
        )
        return res
    finally:
        stop_proc(proxy_proc)
        stop_proc(proc)
        shutil.rmtree(tmpdir, ignore_errors=True)


def run_e5_crash_recovery():
    """E5: Kill server with SIGKILL mid-exam after saving answers and verify 0 loss."""
    from app.protocol import receive_message, send_message

    tmpdir = tempfile.mkdtemp(prefix="exp_e5_")
    db_path = os.path.join(tmpdir, "e5.db")
    port = 19001
    proc = None
    try:
        proc = spawn_server("app.server_async", port, db_path)
        clients = 50
        sessions = []
        for i in range(clients):
            with socket.create_connection(("127.0.0.1", port), timeout=5.0) as sock:
                send_message(sock, {"type": "LOGIN", "username": f"e5_user_{i}", "client_seq": 1})
                sid = receive_message(sock)["session_id"]
                expected = {}
                for q in range(1, 5):
                    qid = f"Q{q}"
                    ans = f"ans_{i}_{q}"
                    seq = q + 1
                    send_message(
                        sock,
                        {"type": "SAVE", "session_id": sid, "question_id": qid, "answer": ans, "client_seq": seq},
                    )
                    ack = receive_message(sock)
                    if ack.get("saved"):
                        expected[qid] = (ans, seq)
                sessions.append((sid, expected))

        # Hard crash (SIGKILL)
        proc.kill()
        proc.wait(timeout=3.0)
        proc = None

        # Restart and recover all 50 sessions
        proc = spawn_server("app.server_async", port, db_path)
        lost = 0
        recovered_ok = 0
        t0 = time.perf_counter()
        for sid, expected in sessions:
            with socket.create_connection(("127.0.0.1", port), timeout=5.0) as sock:
                send_message(sock, {"type": "RESUME", "session_id": sid, "client_seq": 99})
                res = receive_message(sock)
                got = {a["question_id"]: (a["answer"], a["client_seq"]) for a in res.get("answers", [])}
                if got == expected:
                    recovered_ok += 1
                else:
                    lost += len(expected)
        elapsed_s = round(time.perf_counter() - t0, 4)
        out = {
            "experiment_label": "E5_sigkill_crash_recovery",
            "server_model": "async",
            "clients": clients,
            "answers_per_client": 4,
            "total_acknowledged_answers": clients * 4,
            "recovered_clients": recovered_ok,
            "lost_acknowledged_answers": lost,
            "recovery_elapsed_s": elapsed_s,
        }
        print(
            f"[E5_sigkill_crash_recovery] recovered={recovered_ok}/{clients} "
            f"lost_answers={lost} elapsed={elapsed_s}s"
        )
        return out
    finally:
        stop_proc(proc)
        shutil.rmtree(tmpdir, ignore_errors=True)


def main():
    out_dir = "logs/experiments"
    os.makedirs(out_dir, exist_ok=True)
    all_results = []

    # E1: Concurrency comparison (100, 500, 1000, 2000 clients) - exam_flow (LOGIN, GET_PAPER, SAVE, HEARTBEAT, SUBMIT, RESUME)
    for n in (100, 500, 1000, 2000):
        all_results.append(
            run_case(
                f"E1_threaded_exam_{n}",
                "app.server_threaded",
                19000,
                ["--scenario", "exam_flow", "--clients", str(n), "--save-rounds", "2", "--save-interval", "0.05"],
            )
        )
        all_results.append(
            run_case(
                f"E1_async_exam_{n}",
                "app.server_async",
                19001,
                ["--scenario", "exam_flow", "--clients", str(n), "--save-rounds", "2", "--save-interval", "0.05"],
            )
        )

    # E2: Login burst (2,000 logins over 10s and 60s, plus instantaneous 0s spike)
    for win in (0.0, 10.0, 60.0):
        all_results.append(
            run_case(
                f"E2_async_login_burst_{int(win)}s",
                "app.server_async",
                19001,
                ["--scenario", "login_burst", "--clients", "2000", "--burst-window", str(win)],
            )
        )
    all_results.append(
        run_case(
            "E2_threaded_login_burst_10s",
            "app.server_threaded",
            19000,
            ["--scenario", "login_burst", "--clients", "2000", "--burst-window", "10.0"],
        )
    )

    # E3: Submission burst (2,000 submissions within 5 seconds)
    all_results.append(
        run_case(
            "E3_threaded_submit_burst_5s",
            "app.server_threaded",
            19000,
            ["--scenario", "submit_burst", "--clients", "2000", "--burst-window", "5.0"],
        )
    )
    all_results.append(
        run_case(
            "E3_async_submit_burst_5s",
            "app.server_async",
            19001,
            ["--scenario", "submit_burst", "--clients", "2000", "--burst-window", "5.0"],
        )
    )

    # E4: TIME_WAIT comparison (persistent vs per_request)
    all_results.append(
        run_case(
            "E4_time_wait_persistent",
            "app.server_async",
            19001,
            ["--scenario", "time_wait", "--clients", "200", "--requests-per-client", "10", "--connection-mode", "persistent"],
        )
    )
    all_results.append(
        run_case(
            "E4_time_wait_per_request",
            "app.server_async",
            19001,
            ["--scenario", "time_wait", "--clients", "200", "--requests-per-client", "10", "--connection-mode", "per_request"],
        )
    )

    # E5: Disconnect/reconnect (500 clients) + SIGKILL server crash recovery
    all_results.append(
        run_case(
            "E5_disconnect_reconnect_500",
            "app.server_async",
            19001,
            ["--scenario", "disconnect_reconnect", "--clients", "500", "--save-rounds", "3", "--reconnect-delay", "0.2"],
        )
    )
    e5_crash = run_e5_crash_recovery()
    all_results.append(e5_crash)

    # E6: Network conditions via userspace impairment proxy (campus, hostel, mobile)
    for profile in ("campus", "hostel", "mobile"):
        all_results.append(
            run_case(
                f"E6_network_{profile}",
                "app.server_async",
                19001,
                ["--scenario", "exam_flow", "--clients", "100", "--save-rounds", "2", "--save-interval", "0.1"],
                proxy_profile=profile,
            )
        )

    # E7: Overload protection (Slowloris slow clients + legitimate probes)
    all_results.append(
        run_case(
            "E7_slow_client_overload",
            "app.server_async",
            19001,
            ["--scenario", "slow_client", "--clients", "100", "--slow-hold-seconds", "1.5"],
            extra_env={"EXAM_READ_TIMEOUT": "0.5", "EXAM_IDLE_TIMEOUT": "5.0"},
        )
    )

    # E8: TCP_NODELAY enabled vs disabled comparison (100 clients, 10 saves each)
    all_results.append(
        run_case(
            "E8_tcp_nodelay_on",
            "app.server_async",
            19001,
            ["--scenario", "exam_flow", "--clients", "100", "--save-rounds", "5", "--save-interval", "0.02", "--nodelay"],
            extra_env={"EXAM_TCP_NODELAY": "1"},
        )
    )
    all_results.append(
        run_case(
            "E8_tcp_nodelay_off",
            "app.server_async",
            19001,
            ["--scenario", "exam_flow", "--clients", "100", "--save-rounds", "5", "--save-interval", "0.02", "--no-nodelay"],
            extra_env={"EXAM_TCP_NODELAY": "0"},
        )
    )

    json_path = os.path.join(out_dir, "all_experiments.json")
    with open(json_path, "w", encoding="utf-8") as fh:
        json.dump(all_results, fh, indent=2)

    csv_path = os.path.join(out_dir, "summary.csv")
    rows = []
    for r in all_results:
        if "overall_latency" not in r:
            continue
        rows.append(
            {
                "experiment": r["experiment_label"],
                "model": r["server_model"],
                "scenario": r["scenario"],
                "clients": r["clients"],
                "ok": r["successful_clients"],
                "failed": r["failed_clients"],
                "conn_failures": r["connection_failures"],
                "lost_answers": r["lost_acknowledged_answers"],
                "elapsed_s": r["total_elapsed_s"],
                "fairness": r["jains_fairness_index"],
                "mean_ms": r["overall_latency"]["mean_ms"],
                "p95_ms": r["overall_latency"]["p95_ms"],
                "p99_ms": r["overall_latency"]["p99_ms"],
                "max_ms": r["overall_latency"]["max_ms"],
                "login_p95_ms": r["per_operation"].get("LOGIN", {}).get("p95_ms", ""),
                "save_p99_ms": r["per_operation"].get("SAVE", {}).get("p99_ms", ""),
                "submit_p99_ms": r["per_operation"].get("SUBMIT", {}).get("p99_ms", ""),
                "cpu_avg_pct": r["server_resources"].get("cpu_avg_pct", ""),
                "rss_max_mb": r["server_resources"].get("rss_max_mb", ""),
                "fds_max": r["server_resources"].get("fds_max", ""),
                "tcp_tw_after": r["sockstat_after"].get("tcp_tw", ""),
            }
        )
    if rows:
        with open(csv_path, "w", newline="", encoding="utf-8") as fh:
            writer = csv.DictWriter(fh, fieldnames=list(rows[0].keys()))
            writer.writeheader()
            writer.writerows(rows)

    print(f"\nSaved experiment results to {json_path} and {csv_path}")


if __name__ == "__main__":
    main()
