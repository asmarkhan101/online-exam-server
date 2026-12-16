"""Durable SQLite WAL storage layer with persistent read pool and group-commit writer.

Durability guarantee:
    Every write operation (LOGIN session creation, SAVE answer, SUBMIT) is executed
    inside an explicit transaction on a WAL-mode SQLite connection configured with
    ``PRAGMA synchronous=FULL``. Write callers block until ``conn.commit()`` completes
    and flushes the WAL to stable storage before any ACK is returned to a client.
"""

import atexit
import os
import queue
import secrets
import sqlite3
import threading
import time
from contextlib import contextmanager

DB_FILE = os.getenv("EXAM_DB_FILE", "data/exam.db")
DEFAULT_EXAM_DURATION = int(os.getenv("EXAM_DURATION_SECONDS", "3600"))
READ_POOL_SIZE = int(os.getenv("EXAM_DB_READ_POOL", "32"))
MAX_COMMIT_BATCH = int(os.getenv("EXAM_DB_MAX_BATCH", "64"))


class SessionNotFoundError(LookupError):
    """Raised when a session_id does not exist."""


class UnauthorizedSessionError(PermissionError):
    """Raised when a client accesses or attempts to hijack another user's session."""


class ExamSubmittedError(ValueError):
    """Raised when attempting to modify answers after examination submission."""


class ExamExpiredError(ValueError):
    """Raised when attempting to save answers after the session deadline."""


class _WriteTask:
    """Represents one queued write operation waiting for durable commit."""

    __slots__ = ("op_fn", "args", "event", "result", "error")

    def __init__(self, op_fn, args):
        self.op_fn = op_fn
        self.args = args
        self.event = threading.Event()
        self.result = None
        self.error = None


class _StorageEngine:
    """Manages one dedicated WAL writer thread (group commit) and a pooled reader set."""

    def __init__(self):
        self._lock = threading.RLock()
        self._db_path = None
        self._write_queue = None
        self._writer_thread = None
        self._read_pool = None
        self._all_read_conns = []
        self._initialized = False

    def _open_connection(self, db_path, read_only=False):
        parent = os.path.dirname(os.path.abspath(db_path))
        if parent:
            os.makedirs(parent, exist_ok=True)
        conn = sqlite3.connect(db_path, timeout=30.0, check_same_thread=False)
        conn.execute("PRAGMA busy_timeout=30000")
        conn.execute("PRAGMA foreign_keys=ON")
        conn.execute("PRAGMA temp_store=MEMORY")
        if not read_only:
            # Critical durability setting: fsync WAL on every commit.
            conn.execute("PRAGMA synchronous=FULL")
        return conn

    def _migrate_schema(self, conn):
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=FULL")
        conn.execute("PRAGMA foreign_keys=ON")

        conn.execute("""
            CREATE TABLE IF NOT EXISTS sessions (
                session_id TEXT PRIMARY KEY,
                username TEXT UNIQUE NOT NULL,
                submitted INTEGER NOT NULL DEFAULT 0,
                created_at REAL NOT NULL DEFAULT 0,
                expires_at REAL NOT NULL DEFAULT 0,
                submitted_at REAL
            )
        """)

        # Safely migrate older starter databases that lacked timing columns.
        existing_session_cols = {
            row[1] for row in conn.execute("PRAGMA table_info(sessions)").fetchall()
        }
        now = time.time()
        if "created_at" not in existing_session_cols:
            conn.execute(
                "ALTER TABLE sessions ADD COLUMN created_at REAL NOT NULL DEFAULT 0"
            )
            conn.execute("UPDATE sessions SET created_at=? WHERE created_at=0", (now,))
        if "expires_at" not in existing_session_cols:
            conn.execute(
                "ALTER TABLE sessions ADD COLUMN expires_at REAL NOT NULL DEFAULT 0"
            )
            conn.execute(
                "UPDATE sessions SET expires_at=? WHERE expires_at=0",
                (now + DEFAULT_EXAM_DURATION,),
            )
        if "submitted_at" not in existing_session_cols:
            conn.execute("ALTER TABLE sessions ADD COLUMN submitted_at REAL")

        conn.execute("""
            CREATE TABLE IF NOT EXISTS answers (
                session_id TEXT NOT NULL,
                question_id TEXT NOT NULL,
                answer TEXT NOT NULL,
                client_seq INTEGER NOT NULL,
                updated_at REAL NOT NULL DEFAULT 0,
                PRIMARY KEY (session_id, question_id),
                FOREIGN KEY (session_id) REFERENCES sessions(session_id) ON DELETE CASCADE
            )
        """)

        existing_answer_cols = {
            row[1] for row in conn.execute("PRAGMA table_info(answers)").fetchall()
        }
        if "updated_at" not in existing_answer_cols:
            conn.execute(
                "ALTER TABLE answers ADD COLUMN updated_at REAL NOT NULL DEFAULT 0"
            )

        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_answers_session ON answers(session_id)"
        )
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_sessions_username ON sessions(username)"
        )
        conn.commit()

    def ensure_initialized(self, db_path=None):
        target = os.path.abspath(db_path or DB_FILE)
        with self._lock:
            if self._initialized and self._db_path == target:
                if self._writer_thread and self._writer_thread.is_alive():
                    return
            self._shutdown_unlocked()

            self._db_path = target
            init_conn = self._open_connection(target, read_only=False)
            try:
                self._migrate_schema(init_conn)
            finally:
                init_conn.close()

            self._read_pool = queue.LifoQueue(maxsize=READ_POOL_SIZE)
            self._all_read_conns = []
            for _ in range(READ_POOL_SIZE):
                rconn = self._open_connection(target, read_only=True)
                self._all_read_conns.append(rconn)
                self._read_pool.put(rconn)

            self._write_queue = queue.Queue()
            ready = threading.Event()
            self._writer_thread = threading.Thread(
                target=self._writer_loop,
                args=(target, self._write_queue, ready),
                name="sqlite-durable-writer",
                daemon=True,
            )
            self._writer_thread.start()
            ready.wait(timeout=5.0)
            self._initialized = True

    def _writer_loop(self, db_path, write_queue, ready_event):
        conn = self._open_connection(db_path, read_only=False)
        ready_event.set()
        try:
            while True:
                first = write_queue.get()
                if first is None:
                    break

                batch = [first]
                stop_after = False
                while len(batch) < MAX_COMMIT_BATCH:
                    try:
                        nxt = write_queue.get_nowait()
                    except queue.Empty:
                        break
                    if nxt is None:
                        stop_after = True
                        break
                    batch.append(nxt)

                # Group-commit all queued writes inside a single durable transaction.
                # Each operation gets its own SAVEPOINT so one failure cannot poison others.
                try:
                    conn.execute("BEGIN IMMEDIATE")
                    for idx, task in enumerate(batch):
                        sp = f"sp_{idx}"
                        conn.execute(f"SAVEPOINT {sp}")
                        try:
                            task.result = task.op_fn(conn, *task.args)
                            conn.execute(f"RELEASE SAVEPOINT {sp}")
                        except Exception as exc:
                            try:
                                conn.execute(f"ROLLBACK TO SAVEPOINT {sp}")
                                conn.execute(f"RELEASE SAVEPOINT {sp}")
                            except sqlite3.Error:
                                pass
                            task.error = exc
                    conn.commit()
                except Exception as commit_exc:
                    try:
                        conn.rollback()
                    except sqlite3.Error:
                        pass
                    for task in batch:
                        if task.error is None:
                            task.error = commit_exc
                finally:
                    # Only signal callers AFTER commit() has durably flushed WAL.
                    for task in batch:
                        task.event.set()

                if stop_after:
                    break
        finally:
            conn.close()

    def submit_write(self, op_fn, *args):
        self.ensure_initialized()
        task = _WriteTask(op_fn, args)
        self._write_queue.put(task)
        task.event.wait()
        if task.error is not None:
            raise task.error
        return task.result

    @contextmanager
    def read_connection(self):
        self.ensure_initialized()
        conn = self._read_pool.get()
        try:
            yield conn
        finally:
            self._read_pool.put(conn)

    def _shutdown_unlocked(self):
        if self._write_queue is not None and self._writer_thread is not None:
            if self._writer_thread.is_alive():
                self._write_queue.put(None)
                self._writer_thread.join(timeout=5.0)
        for conn in self._all_read_conns:
            try:
                conn.close()
            except sqlite3.Error:
                pass
        self._all_read_conns = []
        self._read_pool = None
        self._write_queue = None
        self._writer_thread = None
        self._initialized = False

    def shutdown(self):
        with self._lock:
            self._shutdown_unlocked()


_engine = _StorageEngine()
atexit.register(_engine.shutdown)


def initialize_database(db_file=None):
    """Initialize SQLite WAL schema and background writer/reader pool."""
    global DB_FILE
    if db_file is not None:
        DB_FILE = db_file
    _engine.ensure_initialized(DB_FILE)


def close_storage():
    """Cleanly flush and close database connections and writer thread."""
    _engine.shutdown()


def _op_create_or_resume_session(conn, username, session_id, duration_seconds):
    now = time.time()

    if session_id:
        row = conn.execute(
            """
            SELECT session_id, username, submitted, created_at, expires_at
            FROM sessions WHERE session_id=?
            """,
            (session_id,),
        ).fetchone()
        if not row:
            raise SessionNotFoundError("Invalid session token")
        if row[1] != username:
            raise UnauthorizedSessionError("Session token does not belong to user")
        return {
            "session_id": row[0],
            "submitted": bool(row[2]),
            "resumed": True,
            "created_at": float(row[3]),
            "expires_at": float(row[4]),
        }

    row = conn.execute(
        """
        SELECT session_id, submitted, created_at, expires_at
        FROM sessions WHERE username=?
        """,
        (username,),
    ).fetchone()
    if row:
        return {
            "session_id": row[0],
            "submitted": bool(row[1]),
            "resumed": True,
            "created_at": float(row[2]),
            "expires_at": float(row[3]),
        }

    new_id = secrets.token_urlsafe(24)
    expires_at = now + duration_seconds
    conn.execute(
        """
        INSERT INTO sessions (session_id, username, submitted, created_at, expires_at)
        VALUES (?, ?, 0, ?, ?)
        """,
        (new_id, username, now, expires_at),
    )
    return {
        "session_id": new_id,
        "submitted": False,
        "resumed": False,
        "created_at": now,
        "expires_at": expires_at,
    }


def create_or_resume_session_full(username, session_id=None, duration_seconds=None):
    """Create a new session or resume an existing one, returning full metadata."""
    duration = DEFAULT_EXAM_DURATION if duration_seconds is None else int(duration_seconds)
    return _engine.submit_write(
        _op_create_or_resume_session,
        username,
        session_id,
        duration,
    )


def create_or_resume_session(username, session_id=None):
    """Backward-compatible wrapper returning (session_id, submitted, resumed)."""
    info = create_or_resume_session_full(username, session_id=session_id)
    return info["session_id"], info["submitted"], info["resumed"]


def get_session(session_id):
    """Fetch authoritative session metadata without opening a new DB connection."""
    with _engine.read_connection() as conn:
        row = conn.execute(
            """
            SELECT session_id, username, submitted, created_at, expires_at, submitted_at
            FROM sessions WHERE session_id=?
            """,
            (session_id,),
        ).fetchone()
        if not row:
            return None
        return {
            "session_id": row[0],
            "username": row[1],
            "submitted": bool(row[2]),
            "created_at": float(row[3]),
            "expires_at": float(row[4]),
            "submitted_at": float(row[5]) if row[5] is not None else None,
        }


def session_status(session_id):
    """Return True if submitted, False if active, or None if session does not exist."""
    info = get_session(session_id)
    return info["submitted"] if info is not None else None


def _op_save_answer(conn, session_id, question_id, answer, client_seq, now):
    sess = conn.execute(
        "SELECT submitted, expires_at FROM sessions WHERE session_id=?",
        (session_id,),
    ).fetchone()
    if not sess:
        raise SessionNotFoundError("Invalid session")
    if sess[0]:
        raise ExamSubmittedError("Exam already submitted")
    expires_at = float(sess[1])
    if expires_at > 0 and now > expires_at:
        raise ExamExpiredError("Exam time expired")

    existing = conn.execute(
        "SELECT answer, client_seq FROM answers WHERE session_id=? AND question_id=?",
        (session_id, question_id),
    ).fetchone()

    if existing is None:
        conn.execute(
            """
            INSERT INTO answers (session_id, question_id, answer, client_seq, updated_at)
            VALUES (?, ?, ?, ?, ?)
            """,
            (session_id, question_id, answer, client_seq, now),
        )
        return {
            "saved": True,
            "duplicate": False,
            "stale": False,
            "client_seq": client_seq,
            "answer": answer,
            "expires_at": expires_at,
        }

    stored_answer, stored_seq = existing[0], int(existing[1])
    if client_seq > stored_seq:
        conn.execute(
            """
            UPDATE answers
            SET answer=?, client_seq=?, updated_at=?
            WHERE session_id=? AND question_id=?
            """,
            (answer, client_seq, now, session_id, question_id),
        )
        return {
            "saved": True,
            "duplicate": False,
            "stale": False,
            "client_seq": client_seq,
            "answer": answer,
            "expires_at": expires_at,
        }

    if client_seq == stored_seq and answer == stored_answer:
        # Exact retry of the latest persisted SAVE: idempotent ACK.
        return {
            "saved": True,
            "duplicate": True,
            "stale": False,
            "client_seq": stored_seq,
            "answer": stored_answer,
            "expires_at": expires_at,
        }

    # Older sequence number or conflicting payload at the same sequence number.
    return {
        "saved": False,
        "duplicate": False,
        "stale": True,
        "client_seq": stored_seq,
        "answer": stored_answer,
        "expires_at": expires_at,
    }


def save_answer(session_id, question_id, answer, client_seq):
    """Durably save an answer if client_seq is newer and exam is still open."""
    return _engine.submit_write(
        _op_save_answer,
        session_id,
        question_id,
        answer,
        client_seq,
        time.time(),
    )


def get_answers(session_id):
    """Return all saved answers for a session ordered by question_id."""
    with _engine.read_connection() as conn:
        rows = conn.execute(
            """
            SELECT question_id, answer, client_seq
            FROM answers
            WHERE session_id=?
            ORDER BY question_id
            """,
            (session_id,),
        ).fetchall()
        return [
            {"question_id": r[0], "answer": r[1], "client_seq": int(r[2])}
            for r in rows
        ]


def get_resume_state(session_id):
    """Fetch session metadata and all persisted answers together."""
    with _engine.read_connection() as conn:
        sess = conn.execute(
            """
            SELECT session_id, username, submitted, created_at, expires_at, submitted_at
            FROM sessions WHERE session_id=?
            """,
            (session_id,),
        ).fetchone()
        if not sess:
            return None
        rows = conn.execute(
            """
            SELECT question_id, answer, client_seq
            FROM answers
            WHERE session_id=?
            ORDER BY question_id
            """,
            (session_id,),
        ).fetchall()
        return {
            "session_id": sess[0],
            "username": sess[1],
            "submitted": bool(sess[2]),
            "created_at": float(sess[3]),
            "expires_at": float(sess[4]),
            "submitted_at": float(sess[5]) if sess[5] is not None else None,
            "answers": [
                {"question_id": r[0], "answer": r[1], "client_seq": int(r[2])}
                for r in rows
            ],
        }


def _op_mark_submitted(conn, session_id, now):
    sess = conn.execute(
        "SELECT submitted, expires_at, submitted_at FROM sessions WHERE session_id=?",
        (session_id,),
    ).fetchone()
    if not sess:
        raise SessionNotFoundError("Invalid session")
    if sess[0]:
        return {
            "submitted": True,
            "already_submitted": True,
            "submitted_at": float(sess[2]) if sess[2] is not None else now,
            "expires_at": float(sess[1]),
        }
    conn.execute(
        "UPDATE sessions SET submitted=1, submitted_at=? WHERE session_id=?",
        (now, session_id),
    )
    return {
        "submitted": True,
        "already_submitted": False,
        "submitted_at": now,
        "expires_at": float(sess[1]),
    }


def mark_submitted(session_id):
    """Idempotently mark an exam session as submitted and flush to disk."""
    return _engine.submit_write(_op_mark_submitted, session_id, time.time())


initialize_database()
