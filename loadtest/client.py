"""Configurable asyncio load generator for the Online Exam TCP Server.

Supports 100 to 2,000+ concurrent clients across scenarios:
  - login_burst: concurrent or windowed LOGIN arrivals
  - exam_flow: LOGIN -> GET_PAPER -> periodic SAVE + HEARTBEAT -> SUBMIT
  - submit_burst: synchronized burst of SUBMIT requests across connected clients
  - disconnect_reconnect: mid-exam disconnect, reconnect, RESUME & durability check
  - time_wait: persistent vs per-request TCP connections to measure TIME_WAIT sockets
  - slow_client: Slowloris partial-frame attack + concurrent legitimate probe
"""

import argparse
import asyncio
import csv
import json
import os
import random
import re
import socket
import statistics
import subprocess
import time
import uuid

import psutil

from app.protocol import async_receive_message, async_send_message, encode_message


def percentile(sorted_values, pct):
    if not sorted_values:
        return 0.0
    idx = min(len(sorted_values) - 1, max(0, int((pct / 100.0) * (len(sorted_values) - 1))))
    return float(sorted_values[idx])


def jains_fairness_index(values):
    """Compute Jain's fairness index: (sum x)^2 / (n * sum x^2). Returns 1.0 if empty."""
    if not values:
        return 1.0
    n = len(values)
    total = sum(values)
    sq_sum = sum(v * v for v in values)
    if sq_sum == 0:
        return 1.0
    return (total * total) / (n * sq_sum)


def summarize_latencies(latencies_ms):
    if not latencies_ms:
        return {
            "count": 0,
            "mean_ms": 0.0,
            "p50_ms": 0.0,
            "p95_ms": 0.0,
            "p99_ms": 0.0,
            "max_ms": 0.0,
        }
    s = sorted(latencies_ms)
    return {
        "count": len(s),
        "mean_ms": round(statistics.mean(s), 3),
        "p50_ms": round(percentile(s, 50), 3),
        "p95_ms": round(percentile(s, 95), 3),
        "p99_ms": round(percentile(s, 99), 3),
        "max_ms": round(s[-1], 3),
    }


def read_sockstat():
    """Parse /proc/net/sockstat on Linux for TCP inuse and TIME_WAIT counts."""
    info = {}
    try:
        with open("/proc/net/sockstat", "r", encoding="utf-8") as fh:
            for line in fh:
                if line.startswith("TCP:"):
                    for k, v in re.findall(r"(\w+)\s+(\d+)", line):
                        info[f"tcp_{k}"] = int(v)
                elif line.startswith("sockets:"):
                    m = re.search(r"used\s+(\d+)", line)
                    if m:
                        info["sockets_used"] = int(m.group(1))
    except OSError:
        pass
    return info


def read_nstat():
    """Read kernel TCP counters via nstat -az (safe non-resetting snapshot)."""
    counters = {}
    try:
        out = subprocess.check_output(
            ["nstat", "-az", "TcpRetransSegs", "TcpActiveOpens", "TcpPassiveOpens", "TcpAttemptFails", "TcpEstabResets"],
            text=True,
            stderr=subprocess.DEVNULL,
        )
        for line in out.splitlines():
            parts = line.split()
            if len(parts) >= 2 and parts[0].startswith("Tcp"):
                counters[parts[0]] = int(parts[1])
    except Exception:
        pass
    return counters


class ServerMonitor:
    """Samples server CPU, RSS memory, threads, and file descriptors during load."""

    def __init__(self, pid):
        self.pid = pid
        self.proc = psutil.Process(pid) if pid else None
        self.cpu_samples = []
        self.rss_mb_samples = []
        self.fd_samples = []
        self.thread_samples = []
        self._stop = False

    async def run(self, interval=0.25):
        if self.proc is None:
            return
        try:
            self.proc.cpu_percent(interval=None)
        except psutil.Error:
            return
        while not self._stop:
            try:
                cpu = self.proc.cpu_percent(interval=None)
                mem = self.proc.memory_info().rss / (1024 * 1024)
                fds = self.proc.num_fds() if hasattr(self.proc, "num_fds") else 0
                threads = self.proc.num_threads()
                self.cpu_samples.append(cpu)
                self.rss_mb_samples.append(mem)
                self.fd_samples.append(fds)
                self.thread_samples.append(threads)
            except psutil.Error:
                break
            await asyncio.sleep(interval)

    def stop(self):
        self._stop = True

    def summary(self):
        if not self.rss_mb_samples:
            return {}
        return {
            "cpu_avg_pct": round(statistics.mean(self.cpu_samples), 2),
            "cpu_max_pct": round(max(self.cpu_samples), 2),
            "rss_avg_mb": round(statistics.mean(self.rss_mb_samples), 2),
            "rss_max_mb": round(max(self.rss_mb_samples), 2),
            "fds_max": max(self.fd_samples) if self.fd_samples else 0,
            "threads_max": max(self.thread_samples) if self.thread_samples else 0,
        }


async def open_connection_with_retry(
    host,
    port,
    timeout=10.0,
    retries=2,
    backoff_base=0.05,
    nodelay=True,
    local_addr=None,
):
    """Connect with exponential backoff + jitter. Returns (reader, writer, attempts)."""
    last_exc = None
    for attempt in range(retries + 1):
        try:
            kwargs = {"local_addr": (local_addr, 0)} if local_addr else {}
            reader, writer = await asyncio.wait_for(
                asyncio.open_connection(host, port, **kwargs),
                timeout=timeout,
            )
            sock = writer.get_extra_info("socket")
            if sock is not None:
                try:
                    sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1 if nodelay else 0)
                except OSError:
                    pass
            return reader, writer, attempt + 1
        except Exception as exc:
            last_exc = exc
            if attempt < retries:
                delay = backoff_base * (2 ** attempt) + random.uniform(0, backoff_base)
                await asyncio.sleep(delay)
    raise last_exc


async def rpc(reader, writer, payload, timeout=15.0):
    started = time.perf_counter()
    await async_send_message(writer, payload)
    reply = await asyncio.wait_for(async_receive_message(reader), timeout=timeout)
    elapsed_ms = (time.perf_counter() - started) * 1000.0
    return reply, elapsed_ms


def _pick_source_ip(source_ips, client_idx):
    if not source_ips:
        return None
    return source_ips[client_idx % len(source_ips)]


async def run_login_burst_client(idx, cfg, run_tag):
    local_ip = _pick_source_ip(cfg.source_ips, idx)
    if cfg.burst_window > 0:
        await asyncio.sleep(random.uniform(0, cfg.burst_window))

    op_latencies = []
    conn_failures = 0
    req_failures = 0
    writer = None
    t0 = time.perf_counter()
    try:
        reader, writer, attempts = await open_connection_with_retry(
            cfg.host,
            cfg.port,
            timeout=cfg.timeout,
            retries=cfg.retries,
            backoff_base=cfg.backoff_base,
            nodelay=cfg.nodelay,
            local_addr=local_ip,
        )
        if attempts > 1:
            conn_failures += attempts - 1
        reply, ms = await rpc(
            reader,
            writer,
            {"type": "LOGIN", "username": f"{run_tag}_user_{idx}", "client_seq": 1},
            timeout=cfg.timeout,
        )
        total_ms = (time.perf_counter() - t0) * 1000.0
        if reply.get("type") == "ACK" and reply.get("action") == "LOGIN":
            op_latencies.append(("LOGIN", total_ms))
            return {"ok": True, "ops": op_latencies, "conn_failures": conn_failures, "req_failures": 0}
        req_failures += 1
        return {"ok": False, "ops": op_latencies, "conn_failures": conn_failures, "req_failures": req_failures}
    except Exception:
        conn_failures += 1
        return {"ok": False, "ops": op_latencies, "conn_failures": conn_failures, "req_failures": 1}
    finally:
        if writer is not None:
            writer.close()
            try:
                await writer.wait_closed()
            except Exception:
                pass


async def run_exam_flow_client(idx, cfg, run_tag):
    local_ip = _pick_source_ip(cfg.source_ips, idx)
    if cfg.burst_window > 0:
        await asyncio.sleep(random.uniform(0, cfg.burst_window))

    ops = []
    conn_failures = 0
    req_failures = 0
    lost_answers = 0
    writer = None
    username = f"{run_tag}_student_{idx}"
    try:
        reader, writer, attempts = await open_connection_with_retry(
            cfg.host,
            cfg.port,
            timeout=cfg.timeout,
            retries=cfg.retries,
            backoff_base=cfg.backoff_base,
            nodelay=cfg.nodelay,
            local_addr=local_ip,
        )
        if attempts > 1:
            conn_failures += attempts - 1

        seq = 1
        r, ms = await rpc(reader, writer, {"type": "LOGIN", "username": username, "client_seq": seq}, cfg.timeout)
        ops.append(("LOGIN", ms))
        if r.get("type") != "ACK":
            req_failures += 1
            return {"ok": False, "ops": ops, "conn_failures": conn_failures, "req_failures": req_failures, "lost": 0}
        sid = r["session_id"]

        seq += 1
        r, ms = await rpc(reader, writer, {"type": "GET_PAPER", "session_id": sid, "client_seq": seq}, cfg.timeout)
        ops.append(("GET_PAPER", ms))
        if r.get("type") != "ACK":
            req_failures += 1

        acked = {}
        for rnd in range(1, cfg.save_rounds + 1):
            if cfg.save_interval > 0:
                await asyncio.sleep(cfg.save_interval)
            qid = f"Q{((rnd - 1) % 10) + 1}"
            ans = f"ans_{idx}_{rnd}"
            seq += 1
            r, ms = await rpc(
                reader,
                writer,
                {"type": "SAVE", "session_id": sid, "question_id": qid, "answer": ans, "client_seq": seq},
                cfg.timeout,
            )
            ops.append(("SAVE", ms))
            if r.get("type") == "ACK" and r.get("saved"):
                acked[qid] = (ans, seq)
            else:
                req_failures += 1

            seq += 1
            hb, hb_ms = await rpc(reader, writer, {"type": "HEARTBEAT", "session_id": sid, "client_seq": seq}, cfg.timeout)
            ops.append(("HEARTBEAT", hb_ms))
            if hb.get("type") != "ACK":
                req_failures += 1

        seq += 1
        sub, sub_ms = await rpc(reader, writer, {"type": "SUBMIT", "session_id": sid, "client_seq": seq}, cfg.timeout)
        ops.append(("SUBMIT", sub_ms))
        if sub.get("type") != "ACK" or not sub.get("submitted"):
            req_failures += 1

        # Verify persisted answers via RESUME
        seq += 1
        res, res_ms = await rpc(reader, writer, {"type": "RESUME", "session_id": sid, "client_seq": seq}, cfg.timeout)
        ops.append(("RESUME", res_ms))
        recovered = {a["question_id"]: (a["answer"], a["client_seq"]) for a in res.get("answers", [])}
        for qid, expected in acked.items():
            if recovered.get(qid) != expected:
                lost_answers += 1

        return {
            "ok": req_failures == 0 and lost_answers == 0,
            "ops": ops,
            "conn_failures": conn_failures,
            "req_failures": req_failures,
            "lost": lost_answers,
        }
    except Exception:
        return {
            "ok": False,
            "ops": ops,
            "conn_failures": conn_failures + 1,
            "req_failures": req_failures + 1,
            "lost": lost_answers,
        }
    finally:
        if writer is not None:
            writer.close()
            try:
                await writer.wait_closed()
            except Exception:
                pass


async def run_submit_burst_client(idx, cfg, run_tag, ready_counter, go_event):
    local_ip = _pick_source_ip(cfg.source_ips, idx)
    ops = []
    conn_failures = 0
    writer = None
    try:
        # Stagger login slightly so setup completes cleanly before the synchronized submit spike.
        await asyncio.sleep(random.uniform(0, min(2.0, cfg.clients / 1000.0)))
        reader, writer, attempts = await open_connection_with_retry(
            cfg.host,
            cfg.port,
            timeout=cfg.timeout,
            retries=cfg.retries,
            backoff_base=cfg.backoff_base,
            nodelay=cfg.nodelay,
            local_addr=local_ip,
        )
        if attempts > 1:
            conn_failures += attempts - 1

        r, lms = await rpc(
            reader,
            writer,
            {"type": "LOGIN", "username": f"{run_tag}_sub_{idx}", "client_seq": 1},
            cfg.timeout,
        )
        ops.append(("LOGIN", lms))
        sid = r["session_id"]

        s_ack, sms = await rpc(
            reader,
            writer,
            {"type": "SAVE", "session_id": sid, "question_id": "Q1", "answer": f"A_{idx}", "client_seq": 2},
            cfg.timeout,
        )
        ops.append(("SAVE", sms))
        if not s_ack.get("saved"):
            return {"ok": False, "ops": ops, "conn_failures": conn_failures, "req_failures": 1, "lost": 0}

        ready_counter["ready"] += 1
        if ready_counter["ready"] >= cfg.clients:
            ready_counter["all_ready"].set()

        await go_event.wait()
        if cfg.burst_window > 0:
            await asyncio.sleep(random.uniform(0, cfg.burst_window))

        sub, sub_ms = await rpc(
            reader,
            writer,
            {"type": "SUBMIT", "session_id": sid, "client_seq": 3},
            cfg.timeout,
        )
        ops.append(("SUBMIT", sub_ms))
        ok = sub.get("type") == "ACK" and sub.get("submitted") is True
        return {"ok": ok, "ops": ops, "conn_failures": conn_failures, "req_failures": 0 if ok else 1, "lost": 0}
    except Exception:
        ready_counter["ready"] += 1
        if ready_counter["ready"] >= cfg.clients:
            ready_counter["all_ready"].set()
        return {"ok": False, "ops": ops, "conn_failures": conn_failures + 1, "req_failures": 1, "lost": 0}
    finally:
        if writer is not None:
            writer.close()
            try:
                await writer.wait_closed()
            except Exception:
                pass


async def run_reconnect_client(idx, cfg, run_tag):
    local_ip = _pick_source_ip(cfg.source_ips, idx)
    ops = []
    conn_failures = 0
    lost = 0
    username = f"{run_tag}_rec_{idx}"
    acked = {}
    sid = None

    writer = None
    try:
        reader, writer, attempts = await open_connection_with_retry(
            cfg.host,
            cfg.port,
            timeout=cfg.timeout,
            retries=cfg.retries,
            backoff_base=cfg.backoff_base,
            nodelay=cfg.nodelay,
            local_addr=local_ip,
        )
        if attempts > 1:
            conn_failures += attempts - 1

        r, lms = await rpc(reader, writer, {"type": "LOGIN", "username": username, "client_seq": 1}, cfg.timeout)
        ops.append(("LOGIN", lms))
        sid = r["session_id"]

        for q in range(1, cfg.save_rounds + 1):
            qid = f"Q{q}"
            ans = f"rec_ans_{idx}_{q}"
            seq = q + 1
            s, sms = await rpc(
                reader,
                writer,
                {"type": "SAVE", "session_id": sid, "question_id": qid, "answer": ans, "client_seq": seq},
                cfg.timeout,
            )
            ops.append(("SAVE", sms))
            if s.get("saved"):
                acked[qid] = (ans, seq)

        # Simulate abrupt client disconnect
        writer.close()
        try:
            await writer.wait_closed()
        except Exception:
            pass
        writer = None

        await asyncio.sleep(cfg.reconnect_delay + random.uniform(0, 0.2))

        # Reconnect and RESUME
        reader, writer, attempts2 = await open_connection_with_retry(
            cfg.host,
            cfg.port,
            timeout=cfg.timeout,
            retries=cfg.retries,
            backoff_base=cfg.backoff_base,
            nodelay=cfg.nodelay,
            local_addr=local_ip,
        )
        if attempts2 > 1:
            conn_failures += attempts2 - 1

        r2, l2ms = await rpc(
            reader,
            writer,
            {"type": "LOGIN", "username": username, "session_id": sid, "client_seq": 100},
            cfg.timeout,
        )
        ops.append(("LOGIN_RECONNECT", l2ms))
        res, res_ms = await rpc(reader, writer, {"type": "RESUME", "session_id": sid, "client_seq": 101}, cfg.timeout)
        ops.append(("RESUME", res_ms))

        recovered = {a["question_id"]: (a["answer"], a["client_seq"]) for a in res.get("answers", [])}
        for qid, expected in acked.items():
            if recovered.get(qid) != expected:
                lost += 1

        ok = r2.get("resumed") is True and lost == 0
        return {"ok": ok, "ops": ops, "conn_failures": conn_failures, "req_failures": 0 if ok else 1, "lost": lost}
    except Exception:
        return {"ok": False, "ops": ops, "conn_failures": conn_failures + 1, "req_failures": 1, "lost": lost}
    finally:
        if writer is not None:
            writer.close()
            try:
                await writer.wait_closed()
            except Exception:
                pass


async def run_time_wait_client(idx, cfg, run_tag):
    local_ip = _pick_source_ip(cfg.source_ips, idx)
    ops = []
    conn_failures = 0
    req_failures = 0
    username = f"{run_tag}_tw_{idx}"

    if cfg.connection_mode == "persistent":
        writer = None
        try:
            reader, writer, attempts = await open_connection_with_retry(
                cfg.host, cfg.port, cfg.timeout, cfg.retries, cfg.backoff_base, cfg.nodelay, local_ip
            )
            if attempts > 1:
                conn_failures += attempts - 1
            r, lms = await rpc(reader, writer, {"type": "LOGIN", "username": username, "client_seq": 1}, cfg.timeout)
            ops.append(("LOGIN", lms))
            sid = r["session_id"]
            for i in range(cfg.requests_per_client):
                hb, hms = await rpc(
                    reader, writer, {"type": "HEARTBEAT", "session_id": sid, "client_seq": i + 2}, cfg.timeout
                )
                ops.append(("HEARTBEAT", hms))
                if hb.get("type") != "ACK":
                    req_failures += 1
            return {"ok": req_failures == 0, "ops": ops, "conn_failures": conn_failures, "req_failures": req_failures, "lost": 0}
        except Exception:
            return {"ok": False, "ops": ops, "conn_failures": conn_failures + 1, "req_failures": req_failures + 1, "lost": 0}
        finally:
            if writer is not None:
                writer.close()
                try:
                    await writer.wait_closed()
                except Exception:
                    pass

    # per_request mode: open and close a fresh TCP connection for every single request!
    sid = None
    for i in range(cfg.requests_per_client + 1):
        writer = None
        try:
            reader, writer, attempts = await open_connection_with_retry(
                cfg.host, cfg.port, cfg.timeout, cfg.retries, cfg.backoff_base, cfg.nodelay, local_ip
            )
            if attempts > 1:
                conn_failures += attempts - 1
            if i == 0:
                r, ms = await rpc(reader, writer, {"type": "LOGIN", "username": username, "client_seq": 1}, cfg.timeout)
                ops.append(("LOGIN", ms))
                sid = r["session_id"]
            else:
                r, ms = await rpc(
                    reader, writer, {"type": "HEARTBEAT", "session_id": sid, "client_seq": i + 1}, cfg.timeout
                )
                ops.append(("HEARTBEAT", ms))
                if r.get("type") != "ACK":
                    req_failures += 1
        except Exception:
            conn_failures += 1
            req_failures += 1
        finally:
            if writer is not None:
                writer.close()
                try:
                    await writer.wait_closed()
                except Exception:
                    pass
    return {"ok": req_failures == 0, "ops": ops, "conn_failures": conn_failures, "req_failures": req_failures, "lost": 0}


async def run_slow_client_scenario(cfg, run_tag):
    """Spawn slowloris partial-frame attackers alongside normal probe clients."""
    partial = encode_message({"type": "LOGIN", "username": "slow_attacker"})[:3]

    async def slow_attacker():
        writer = None
        started = time.perf_counter()
        try:
            reader, writer, _ = await open_connection_with_retry(
                cfg.host, cfg.port, timeout=5.0, retries=0, nodelay=True
            )
            writer.write(partial)
            await writer.drain()
            # Wait to observe whether server drops the stalled partial frame.
            data = await asyncio.wait_for(reader.read(1024), timeout=cfg.slow_hold_seconds)
            dropped = (data == b"")
            return {"dropped": dropped, "elapsed_ms": (time.perf_counter() - started) * 1000.0}
        except Exception:
            return {"dropped": True, "elapsed_ms": (time.perf_counter() - started) * 1000.0}
        finally:
            if writer is not None:
                writer.close()
                try:
                    await writer.wait_closed()
                except Exception:
                    pass

    async def legitimate_probe(i):
        await asyncio.sleep(0.3)
        return await run_login_burst_client(i, cfg, f"{run_tag}_legit")

    attackers = [asyncio.create_task(slow_attacker()) for _ in range(cfg.clients)]
    probes = [asyncio.create_task(legitimate_probe(i)) for i in range(10)]
    att_res = await asyncio.gather(*attackers)
    probe_res = await asyncio.gather(*probes)
    dropped_count = sum(1 for r in att_res if r["dropped"])
    probe_ok = sum(1 for r in probe_res if r["ok"])
    return att_res, probe_res, dropped_count, probe_ok


async def execute_load_test(cfg):
    run_tag = uuid.uuid4().hex[:8]
    sock_before = read_sockstat()
    nstat_before = read_nstat()
    monitor = ServerMonitor(cfg.server_pid)
    monitor_task = asyncio.create_task(monitor.run())

    wall_start = time.perf_counter()
    results = []
    extra = {}

    if cfg.scenario == "login_burst":
        tasks = [run_login_burst_client(i, cfg, run_tag) for i in range(cfg.clients)]
        results = await asyncio.gather(*tasks)

    elif cfg.scenario == "exam_flow":
        tasks = [run_exam_flow_client(i, cfg, run_tag) for i in range(cfg.clients)]
        results = await asyncio.gather(*tasks)

    elif cfg.scenario == "submit_burst":
        ready_counter = {"ready": 0, "all_ready": asyncio.Event()}
        go_event = asyncio.Event()
        tasks = [
            asyncio.create_task(run_submit_burst_client(i, cfg, run_tag, ready_counter, go_event))
            for i in range(cfg.clients)
        ]
        try:
            await asyncio.wait_for(ready_counter["all_ready"].wait(), timeout=60.0)
        except asyncio.TimeoutError:
            pass
        burst_start = time.perf_counter()
        go_event.set()
        results = await asyncio.gather(*tasks)
        extra["submit_burst_wall_s"] = round(time.perf_counter() - burst_start, 4)

    elif cfg.scenario == "disconnect_reconnect":
        tasks = [run_reconnect_client(i, cfg, run_tag) for i in range(cfg.clients)]
        results = await asyncio.gather(*tasks)

    elif cfg.scenario == "time_wait":
        tasks = [run_time_wait_client(i, cfg, run_tag) for i in range(cfg.clients)]
        results = await asyncio.gather(*tasks)
        extra["connection_mode"] = cfg.connection_mode

    elif cfg.scenario == "slow_client":
        att_res, probe_res, dropped_count, probe_ok = await run_slow_client_scenario(cfg, run_tag)
        results = probe_res
        extra["slow_attackers"] = cfg.clients
        extra["slow_attackers_dropped"] = dropped_count
        extra["legitimate_probes"] = len(probe_res)
        extra["legitimate_probes_ok"] = probe_ok

    total_elapsed_s = time.perf_counter() - wall_start
    monitor.stop()
    await monitor_task
    sock_after = read_sockstat()
    nstat_after = read_nstat()

    per_op = {}
    client_means = []
    all_latencies = []
    successful = 0
    conn_failures = 0
    req_failures = 0
    lost_answers = 0

    for res in results:
        if res.get("ok"):
            successful += 1
        conn_failures += res.get("conn_failures", 0)
        req_failures += res.get("req_failures", 0)
        lost_answers += res.get("lost", 0)
        c_lats = []
        for op_name, ms in res.get("ops", []):
            per_op.setdefault(op_name, []).append(ms)
            all_latencies.append(ms)
            c_lats.append(ms)
        if c_lats:
            client_means.append(statistics.mean(c_lats))

    total_clients = len(results)
    failed = total_clients - successful
    nstat_delta = {
        k: nstat_after.get(k, 0) - nstat_before.get(k, 0)
        for k in nstat_after
    }

    report = {
        "scenario": cfg.scenario,
        "host": cfg.host,
        "port": cfg.port,
        "clients": cfg.clients,
        "burst_window_s": cfg.burst_window,
        "nodelay": cfg.nodelay,
        "total_elapsed_s": round(total_elapsed_s, 4),
        "successful_clients": successful,
        "failed_clients": failed,
        "failure_rate_pct": round((failed / total_clients) * 100.0, 3) if total_clients else 0.0,
        "connection_failures": conn_failures,
        "request_failures": req_failures,
        "lost_acknowledged_answers": lost_answers,
        "jains_fairness_index": round(jains_fairness_index(client_means), 5),
        "overall_latency": summarize_latencies(all_latencies),
        "per_operation": {op: summarize_latencies(vals) for op, vals in per_op.items()},
        "server_resources": monitor.summary(),
        "sockstat_before": sock_before,
        "sockstat_after": sock_after,
        "nstat_delta": nstat_delta,
        **extra,
    }
    return report


def write_outputs(report, json_out, csv_out):
    if json_out:
        os.makedirs(os.path.dirname(os.path.abspath(json_out)), exist_ok=True)
        with open(json_out, "w", encoding="utf-8") as fh:
            json.dump(report, fh, indent=2)

    if csv_out:
        os.makedirs(os.path.dirname(os.path.abspath(csv_out)), exist_ok=True)
        flat = {
            "scenario": report["scenario"],
            "port": report["port"],
            "clients": report["clients"],
            "total_elapsed_s": report["total_elapsed_s"],
            "successful_clients": report["successful_clients"],
            "failed_clients": report["failed_clients"],
            "failure_rate_pct": report["failure_rate_pct"],
            "connection_failures": report["connection_failures"],
            "lost_acknowledged_answers": report["lost_acknowledged_answers"],
            "jains_fairness_index": report["jains_fairness_index"],
            "mean_ms": report["overall_latency"]["mean_ms"],
            "p95_ms": report["overall_latency"]["p95_ms"],
            "p99_ms": report["overall_latency"]["p99_ms"],
            "max_ms": report["overall_latency"]["max_ms"],
            "cpu_avg_pct": report["server_resources"].get("cpu_avg_pct", ""),
            "rss_max_mb": report["server_resources"].get("rss_max_mb", ""),
            "fds_max": report["server_resources"].get("fds_max", ""),
            "tcp_tw_after": report["sockstat_after"].get("tcp_tw", ""),
            "retrans_delta": report["nstat_delta"].get("TcpRetransSegs", ""),
        }
        write_header = not os.path.exists(csv_out)
        with open(csv_out, "a", newline="", encoding="utf-8") as fh:
            writer = csv.DictWriter(fh, fieldnames=list(flat.keys()))
            if write_header:
                writer.writeheader()
            writer.writerow(flat)


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description="Asyncio Load Generator for Online Exam Server")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=9000)
    parser.add_argument("--clients", type=int, default=100)
    parser.add_argument(
        "--scenario",
        default="login_burst",
        choices=[
            "login_burst",
            "exam_flow",
            "submit_burst",
            "disconnect_reconnect",
            "time_wait",
            "slow_client",
        ],
    )
    parser.add_argument("--burst-window", type=float, default=0.0)
    parser.add_argument("--save-rounds", type=int, default=3)
    parser.add_argument("--save-interval", type=float, default=0.5)
    parser.add_argument("--reconnect-delay", type=float, default=0.5)
    parser.add_argument("--requests-per-client", type=int, default=5)
    parser.add_argument("--connection-mode", default="persistent", choices=["persistent", "per_request"])
    parser.add_argument("--slow-hold-seconds", type=float, default=20.0)
    parser.add_argument("--timeout", type=float, default=15.0)
    parser.add_argument("--retries", type=int, default=2)
    parser.add_argument("--backoff-base", type=float, default=0.05)
    parser.add_argument("--nodelay", action=argparse.BooleanOptionalAction, default=True)
    parser.add_argument("--source-ips", default="")
    parser.add_argument("--server-pid", type=int, default=0)
    parser.add_argument("--json-out", default="")
    parser.add_argument("--csv-out", default="")
    args = parser.parse_args(argv)
    args.source_ips = [ip.strip() for ip in args.source_ips.split(",") if ip.strip()]
    return args


def main(argv=None):
    cfg = parse_args(argv)
    print(f"Running scenario={cfg.scenario} clients={cfg.clients} target={cfg.host}:{cfg.port}...")
    report = asyncio.run(execute_load_test(cfg))
    write_outputs(report, cfg.json_out, cfg.csv_out)

    print("\n========== LOAD TEST RESULTS ==========")
    print(f"Scenario:           {report['scenario']}")
    print(f"Clients:            {report['clients']}")
    print(f"Successful clients: {report['successful_clients']}")
    print(f"Failed clients:     {report['failed_clients']} ({report['failure_rate_pct']}%)")
    print(f"Conn failures:      {report['connection_failures']}")
    print(f"Lost acked answers: {report['lost_acknowledged_answers']}")
    print(f"Total elapsed:      {report['total_elapsed_s']:.3f} s")
    print(f"Jain's fairness:    {report['jains_fairness_index']:.5f}")
    lat = report["overall_latency"]
    print(
        f"Overall latency:    mean={lat['mean_ms']:.2f} ms | "
        f"p95={lat['p95_ms']:.2f} ms | p99={lat['p99_ms']:.2f} ms | max={lat['max_ms']:.2f} ms"
    )
    for op, stats in report["per_operation"].items():
        print(
            f"  {op:15s}: n={stats['count']} mean={stats['mean_ms']:.2f} ms "
            f"p95={stats['p95_ms']:.2f} ms p99={stats['p99_ms']:.2f} ms"
        )
    if report["server_resources"]:
        sr = report["server_resources"]
        print(
            f"Server resources:   cpu_avg={sr['cpu_avg_pct']}% rss_max={sr['rss_max_mb']} MB "
            f"fds_max={sr['fds_max']} threads_max={sr['threads_max']}"
        )
    if report["sockstat_after"]:
        print(
            f"Sockets after:      tw={report['sockstat_after'].get('tcp_tw', 0)} "
            f"inuse={report['sockstat_after'].get('tcp_inuse', 0)}"
        )
    print("=======================================\n")


if __name__ == "__main__":
    main()
