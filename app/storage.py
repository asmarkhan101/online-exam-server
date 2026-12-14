import sqlite3

DB_FILE = "data/exam.db"


def get_connection():
    return sqlite3.connect(DB_FILE)


def initialize_database():
    connection = get_connection()

    connection.execute("PRAGMA journal_mode=WAL")
    connection.execute("PRAGMA synchronous=FULL")

    connection.execute("""
        CREATE TABLE IF NOT EXISTS answers (
            session_id TEXT,
            question_id TEXT,
            answer TEXT,
            client_seq INTEGER,
            PRIMARY KEY (session_id, question_id)
        )
    """)

    connection.commit()
    connection.close()


def save_answer(session_id, question_id, answer, client_seq):
    connection = get_connection()

    try:
        connection.execute("BEGIN IMMEDIATE")

        connection.execute("""
            INSERT INTO answers
            (session_id, question_id, answer, client_seq)
            VALUES (?, ?, ?, ?)

            ON CONFLICT(session_id, question_id)
            DO UPDATE SET
                answer = excluded.answer,
                client_seq = excluded.client_seq

            WHERE excluded.client_seq > answers.client_seq
        """, (session_id, question_id, answer, client_seq))

        connection.commit()

        return True

    except Exception:
        connection.rollback()
        raise

    finally:
        connection.close()