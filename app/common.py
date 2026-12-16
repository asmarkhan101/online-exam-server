"""Shared exam application protocol logic, validation, and authoritative timer."""

import json
import os
import time

from . import storage

EXAM_DURATION = int(os.getenv("EXAM_DURATION_SECONDS", "3600"))
MAX_CONNECTIONS = int(os.getenv("MAX_CONNECTIONS", "2500"))
MAX_CONNECTIONS_PER_IP = int(os.getenv("EXAM_MAX_CONNS_PER_IP", "2500"))
IDLE_TIMEOUT = float(os.getenv("EXAM_IDLE_TIMEOUT", "60"))
READ_TIMEOUT = float(os.getenv("EXAM_READ_TIMEOUT", "15"))
RATE_LIMIT_RPS = float(os.getenv("EXAM_RATE_LIMIT_RPS", "100.0"))
RATE_LIMIT_BURST = float(os.getenv("EXAM_RATE_LIMIT_BURST", "200.0"))

MAX_USERNAME_LEN = 80
MAX_QUESTION_ID_LEN = 64
MAX_ANSWER_LEN = 16384

START_TIME = time.time()

DEFAULT_PAPER = [
    {
        "question_id": "Q1",
        "text": "Which transport-layer protocol provides reliable, ordered byte-stream delivery?",
        "options": ["A: UDP", "B: TCP", "C: ICMP", "D: ARP"],
    },
    {
        "question_id": "Q2",
        "text": "What is the primary purpose of length-prefix framing over a TCP socket?",
        "options": [
            "A: Encrypt application payloads",
            "B: Delimit message boundaries on a byte stream",
            "C: Bypass the three-way handshake",
            "D: Eliminate TIME_WAIT sockets",
        ],
    },
    {
        "question_id": "Q3",
        "text": "Which SQLite journal mode allows concurrent readers alongside an active writer?",
        "options": ["A: DELETE", "B: TRUNCATE", "C: WAL", "D: MEMORY"],
    },
    {
        "question_id": "Q4",
        "text": "What does disabling Nagle's algorithm via TCP_NODELAY accomplish?",
        "options": [
            "A: Sends small packets immediately without coalescing delay",
            "B: Doubles the OS listen backlog",
            "C: Disables TCP checksums",
            "D: Prevents packet loss on wireless links",
        ],
    },
    {
        "question_id": "Q5",
        "text": "Why does TCP keep a closed connection in TIME_WAIT for 2*MSL?",
        "options": [
            "A: To allow delayed duplicate segments to expire and ensure final ACK delivery",
            "B: To compress remaining socket buffers",
            "C: To reset DNS caches",
            "D: To hold the application thread open",
        ],
    },
    {
        "question_id": "Q6",
        "text": "What does idempotency guarantee for duplicate SAVE or SUBMIT requests?",
        "options": [
            "A: Repeated identical requests produce the same state without duplication",
            "B: Requests bypass authentication",
            "C: Every retry creates a new database row",
            "D: Latency drops to zero",
        ],
    },
    {
        "question_id": "Q7",
        "text": "Which system call configuration ensures SQLite commits flush to disk before ACK?",
        "options": [
            "A: PRAGMA synchronous=OFF",
            "B: PRAGMA synchronous=FULL",
            "C: PRAGMA temp_store=MEMORY",
            "D: PRAGMA cache_size=100",
        ],
    },
    {
        "question_id": "Q8",
        "text": "Why can strict per-IP connection limits harm university exam deployments?",
        "options": [
            "A: Many legitimate students often share one public IP behind campus NAT",
            "B: IP addresses change every TCP segment",
            "C: Loopback interfaces do not have IP addresses",
            "D: TCP does not carry source IP headers",
        ],
    },
    {
        "question_id": "Q9",
        "text": "In Little's Law (L = lambda * W), what does W represent?",
        "options": [
            "A: Average arrival rate",
            "B: Average time a request spends in the system",
            "C: Maximum TCP window size",
            "D: Packet loss probability",
        ],
    },
    {
        "question_id": "Q10",
        "text": "What value of Jain's Fairness Index indicates completely equal resource sharing?",
        "options": ["A: 0.0", "B: 0.5", "C: 0.9", "D: 1.0"],
    },
]


def _load_paper():
    paper_file = os.getenv("EXAM_PAPER_FILE")
    if paper_file and os.path.exists(paper_file):
        with open(paper_file, "r", encoding="utf-8") as fh:
            data = json.load(fh)
        if isinstance(data, list) and data:
            return data
    return DEFAULT_PAPER


EXAM_PAPER = _load_paper()


def remaining_seconds(expires_at=None):
    """Return authoritative remaining exam seconds based on server wall clock."""
    if expires_at is not None and expires_at > 0:
        return max(0, int(expires_at - time.time()))
    elapsed = int(time.time() - START_TIME)
    return max(0, EXAM_DURATION - elapsed)


def _error(message, client_seq=None):
    err = {"type": "ERROR", "error": message}
    if client_seq is not None:
        err["client_seq"] = client_seq
    return err


def _parse_client_seq(message, required=False):
    seq = message.get("client_seq")
    if seq is None:
        if required:
            return None, "client_seq is required"
        return 0, None
    # Note: in Python isinstance(True, int) is True, so explicitly reject bool.
    if isinstance(seq, bool) or not isinstance(seq, int) or seq < 0 or seq > (2**63 - 1):
        return None, "client_seq must be a non-negative integer"
    return seq, None


def _validate_username(raw):
    if not isinstance(raw, str):
        return None
    username = raw.strip()
    if not username or len(username) > MAX_USERNAME_LEN:
        return None
    if any(ord(ch) < 32 for ch in username):
        return None
    return username


def handle_request(message):
    """Validate and process one decoded client request dict."""
    if not isinstance(message, dict):
        return _error("Invalid message: expected JSON object")

    request_type = message.get("type")
    if not isinstance(request_type, str) or not request_type:
        return _error("Request type is required")

    # LOGIN
    if request_type == "LOGIN":
        seq, seq_err = _parse_client_seq(message, required=False)
        if seq_err:
            return _error(seq_err)

        username = _validate_username(message.get("username"))
        if not username:
            return _error("A valid username (1-80 chars) is required", client_seq=seq)

        req_sid = message.get("session_id")
        if req_sid is not None and (not isinstance(req_sid, str) or not req_sid.strip()):
            return _error("Invalid session_id format", client_seq=seq)

        try:
            info = storage.create_or_resume_session_full(
                username,
                session_id=req_sid.strip() if isinstance(req_sid, str) else None,
                duration_seconds=EXAM_DURATION,
            )
        except storage.SessionNotFoundError as exc:
            return _error(str(exc), client_seq=seq)
        except storage.UnauthorizedSessionError as exc:
            return _error(str(exc), client_seq=seq)

        return {
            "type": "ACK",
            "action": "LOGIN",
            "session_id": info["session_id"],
            "resumed": info["resumed"],
            "submitted": info["submitted"],
            "client_seq": seq,
            "remaining_seconds": remaining_seconds(info["expires_at"]),
            "server_time": int(time.time()),
        }

    if request_type not in ("SAVE", "GET_PAPER", "HEARTBEAT", "RESUME", "SUBMIT"):
        return _error(f"Unknown request type: {request_type}")

    seq, seq_err = _parse_client_seq(message, required=(request_type == "SAVE"))
    if seq_err:
        return _error(seq_err)

    session_id = message.get("session_id")
    if not isinstance(session_id, str) or not session_id.strip():
        return _error("Invalid session", client_seq=seq)
    session_id = session_id.strip()

    req_username = message.get("username")

    # SAVE: single atomic write transaction validates session, submitted, and expiry.
    if request_type == "SAVE":
        if req_username is not None:
            sess_info = storage.get_session(session_id)
            if sess_info is None:
                return _error("Invalid session", client_seq=seq)
            if sess_info["username"] != str(req_username).strip():
                return _error("Unauthorized session access", client_seq=seq)

        raw_qid = message.get("question_id")
        if not isinstance(raw_qid, str):
            return _error("Invalid question_id", client_seq=seq)
        question_id = raw_qid.strip()
        if not question_id or len(question_id) > MAX_QUESTION_ID_LEN:
            return _error("Invalid question_id", client_seq=seq)

        answer = message.get("answer")
        if not isinstance(answer, str) or len(answer) > MAX_ANSWER_LEN:
            return _error("Invalid answer: must be a string within size limit", client_seq=seq)

        try:
            saved = storage.save_answer(session_id, question_id, answer, seq)
        except storage.SessionNotFoundError:
            return _error("Invalid session", client_seq=seq)
        except storage.ExamSubmittedError:
            return _error("Exam already submitted", client_seq=seq)
        except storage.ExamExpiredError:
            return _error("Exam time expired", client_seq=seq)

        expires_at = saved.pop("expires_at", None)
        return {
            "type": "ACK",
            "action": "SAVE",
            "question_id": question_id,
            **saved,
            "received_seq": seq,
            "remaining_seconds": remaining_seconds(expires_at),
        }

    # SUBMIT: single atomic idempotent write transaction.
    if request_type == "SUBMIT":
        if req_username is not None:
            sess_info = storage.get_session(session_id)
            if sess_info is None:
                return _error("Invalid session", client_seq=seq)
            if sess_info["username"] != str(req_username).strip():
                return _error("Unauthorized session access", client_seq=seq)

        try:
            sub_info = storage.mark_submitted(session_id)
        except storage.SessionNotFoundError:
            return _error("Invalid session", client_seq=seq)

        return {
            "type": "ACK",
            "action": "SUBMIT",
            "submitted": sub_info["submitted"],
            "already_submitted": sub_info["already_submitted"],
            "submitted_at": sub_info["submitted_at"],
            "client_seq": seq,
            "remaining_seconds": remaining_seconds(sub_info["expires_at"]),
        }

    # RESUME: single consistent read of session + answers.
    if request_type == "RESUME":
        state = storage.get_resume_state(session_id)
        if state is None:
            return _error("Invalid session", client_seq=seq)
        if req_username is not None and state["username"] != str(req_username).strip():
            return _error("Unauthorized session access", client_seq=seq)
        return {
            "type": "ACK",
            "action": "RESUME",
            "answers": state["answers"],
            "submitted": state["submitted"],
            "client_seq": seq,
            "remaining_seconds": remaining_seconds(state["expires_at"]),
        }

    # GET_PAPER and HEARTBEAT: single read lookup for session & authoritative timer.
    sess_info = storage.get_session(session_id)
    if sess_info is None:
        return _error("Invalid session", client_seq=seq)
    if req_username is not None and sess_info["username"] != str(req_username).strip():
        return _error("Unauthorized session access", client_seq=seq)

    rem = remaining_seconds(sess_info["expires_at"])

    if request_type == "GET_PAPER":
        return {
            "type": "ACK",
            "action": "GET_PAPER",
            "paper": EXAM_PAPER,
            "submitted": sess_info["submitted"],
            "client_seq": seq,
            "remaining_seconds": rem,
        }

    # HEARTBEAT
    return {
        "type": "ACK",
        "action": "HEARTBEAT",
        "submitted": sess_info["submitted"],
        "client_seq": seq,
        "remaining_seconds": rem,
        "server_time": int(time.time()),
    }
