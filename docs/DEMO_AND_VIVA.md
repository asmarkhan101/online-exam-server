# 10-Minute Live Demonstration Plan & Viva Preparation

## Part A: 10-Minute Demonstration Plan

Run all commands from `~/online-exam-server` inside Ubuntu WSL with `venv` activated:
```bash
cd ~/online-exam-server
source venv/bin/activate
```

| Time | Step | What to Show | Exact Command / Action |
|---|---|---|---|
| **0:00–1:00** | **1. Start Threaded Server (V1)** | Start `app/server_threaded.py` on port `9000` in Terminal 1; verify listening socket | `python -m app.server_threaded` <br> (In Terminal 3: `ss -lnt \| grep 9000`) |
| **1:00–2:00** | **2. Start Asyncio Server (V3)** | Start `app/server_async.py` on port `9001` in Terminal 2; verify listening socket | `python -m app.server_async` <br> (`ss -lnt \| grep 9001`) |
| **2:00–6:00** | **3–8. Interactive Student Lifecycle** | Run the interactive demo snippet below against port `9001` (or `9000`):<br>3. Student `LOGIN`<br>4. `GET_PAPER`<br>5. `SAVE` answers + stale seq test<br>6. Disconnect & reconnect<br>7. `RESUME` & recover answers<br>8. `SUBMIT` & post-submit lock | `python -m loadtest.demo_student --port 9001` |
| **6:00–8:30** | **9. Run Live Load Test** | Run 500 or 2,000 concurrent clients against port `9001` (`login_burst` and `exam_flow`) | `python -m loadtest.client --host 127.0.0.1 --port 9001 --clients 500 --scenario exam_flow --save-rounds 2 --save-interval 0.1` |
| **8:30–10:00** | **10. Display Metrics & Tests** | Show summary metrics (`p95`, `p99`, Jain's fairness, `0` lost answers, `RSS`, `FDs`), `ss -s`, and run the 20-test suite | `python -m unittest discover -s tests -v` |

*(Wait — let's include a clean `loadtest/demo_student.py` script so steps 3–8 run cleanly in one command with clear step-by-step console output during the live demo!)*

---

## Part B: Common Viva Questions and Answers

### 1. Why did you need custom framing over TCP? (TCP Byte-Stream Framing)
TCP is a reliable **byte-stream** protocol, not a message-oriented protocol. A single `send()` on the client can be split across multiple `recv()` calls (partial read), or two small JSON messages can arrive together in one `recv()` buffer. Prefixing every UTF-8 JSON message with a 4-byte big-endian unsigned integer (`!I`) tells the receiver the exact payload boundary before decoding.

### 2. Explain the TCP Three-Way Handshake and `listen(backlog)`.
1. Client sends **`SYN`** (initial sequence number). Server places entry in the **SYN queue** (`tcp_max_syn_backlog`, 512 on our host).
2. Server replies **`SYN-ACK`**.
3. Client replies **`ACK`**. Kernel moves the completed connection to the **Accept queue** (`min(backlog, somaxconn)` = 2048 here) until the server calls `accept()`.
If `accept()` stalls during a login burst, the accept queue fills and new connections drop or time out.

### 3. Threading (`server_threaded.py`) vs Asyncio (`server_async.py`)
- **Threading (V1):** Spawns 1 OS thread per client. Simple blocking code, but 2,000 clients create **2,002 OS threads** and **81.15 MB RSS** with high context-switching cost (`3.01s` for 0s submit burst).
- **Asyncio (V3):** Multiplexes all 2,000 sockets on a single `epoll` event loop and offloads SQLite calls to separate read/write thread pools (`14–66` threads, **46.8–64.5 MB RSS**, `1.60s` for 0s submit burst).

### 4. How does SQLite WAL mode work and why keep `PRAGMA synchronous=FULL`?
In **WAL (Write-Ahead Logging)** mode, modifications are appended sequentially to `exam.db-wal` instead of overwriting the main database file immediately, allowing **concurrent readers** (`GET_PAPER`, `HEARTBEAT`, `RESUME`) alongside a writer. Keeping `PRAGMA synchronous=FULL` ensures SQLite calls `fsync()` on the WAL before `commit()` returns—guaranteeing acknowledged answers survive `SIGKILL` or power loss. Group commit batches concurrent writes into one `fsync` without weakening durability.

### 5. What is `TCP_NODELAY` and why enable it?
`TCP_NODELAY=1` disables **Nagle's algorithm (RFC 896)**, which normally delays small packets until prior unacknowledged bytes are ACKed. Combined with TCP Delayed ACK on the receiver, Nagle's algorithm can add ~40 ms stalls to small JSON request/response RPCs. Disabling Nagle sends `SAVE`/`ACK` frames immediately.

### 6. What is `TIME_WAIT` and how did Experiment E4 demonstrate it?
When a TCP endpoint performs an active `close()`, the kernel keeps that 4-tuple in `TIME_WAIT` for `2 * MSL` (60s on Linux) so delayed packets from the old connection aren't confused with a new connection on the same port. In E4 (200 clients × 11 RPCs), per-request connections created **+1,739 `TIME_WAIT` sockets** vs **+28** for persistent connections. Persistent connections prevent ephemeral port exhaustion at 2,000+ students.

### 7. What happens during TCP Congestion Control and Retransmissions?
On Linux (`cubic` congestion control), the sender scales its congestion window (`cwnd`) up until packet loss or ECN occurs. A lost segment is recovered via **3 duplicate ACKs (Fast Retransmit)** or a **Retransmission Timeout (RTO)**, sharply increasing tail latency (`p95`/`p99`) on lossy mobile links without losing application data.

### 8. Why do strict per-IP connection limits break behind University NAT?
Behind university or hostel **NAT (Network Address Translation)**, 500–2,000 legitimate students share **one public IPv4 address**. A low per-IP cap (e.g., 10 connections/IP) blocks exam halls. We set a high default (`EXAM_MAX_CONNS_PER_IP=2500`) and protect the server using global admission caps, per-connection token-bucket rate limiting, and Slowloris frame deadlines instead.

### 9. Why use Application `HEARTBEAT`s when TCP has `SO_KEEPALIVE`?
TCP keepalive probes only check reachability at long OS intervals and carry no application payload. Application `HEARTBEAT` frames synchronize the **authoritative server countdown clock** (`remaining_seconds`), verify the session is still valid/unsubmitted, and keep NAT translation mappings active.

### 10. Explain Idempotency and Monotonic Sequence Numbers.
- **Idempotency:** Retrying the exact same `SAVE` (same `session_id`, `question_id`, `answer`, `client_seq`) or calling `SUBMIT` twice produces the exact same DB state without duplicate rows or errors.
- **Monotonicity:** If packet reordering or a stale browser tab sends `client_seq=2` after `client_seq=5` was committed, `WHERE client_seq > stored_seq` rejects the stale overwrite (`saved=False, stale=True`).

### 11. What does "Durable Acknowledgement" mean?
The server never sends an `ACK` for `SAVE` or `SUBMIT` until `conn.commit()` (with `PRAGMA synchronous=FULL`) has returned from SQLite. Verified in E5: even after `SIGKILL`, `50/50` clients recovered `200/200` acknowledged answers (`0` lost).

### 12. Explain Little's Law ($L = \lambda W$) in this system.
Little's Law relates average concurrency in a stable system ($L$) to arrival rate ($\lambda$) and average response time ($W$). At 2,000 students autosaving every 30s ($\lambda_{\text{save}} \approx 66.7\text{ req/s}$) with $W_{\text{save}} = 2.30\text{ ms}$, average in-flight writes are $L = 66.7 \times 0.0023 \approx 0.153$—proving ample headroom before queueing saturation.

### 13. What is Jain's Fairness Index?
$$J(x_1, \dots, x_n) = \frac{(\sum x_i)^2}{n \sum x_i^2} \in \left[\frac{1}{n}, 1\right]$$
Values near `1.0` mean all students receive equal latency/service without starvation. Under 2,000-client concurrent load (`E1_async_exam_2000`), our server achieved **$J = 0.991$** (target $\ge 0.9$).
