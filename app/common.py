import time
import os

from . import storage

EXAM_DURATION = int(os.getenv("EXAM_DURATION_SECONDS", "3600"))

START_TIME = time.time()


def remaining_seconds():

    elapsed = int(time.time() - START_TIME)

    return max(0, EXAM_DURATION - elapsed)


def handle_request(message):

    if not isinstance(message, dict):
        return {"type": "ERROR", "error": "Invalid message"}

    request_type = message.get("type")

    # LOGIN
    if request_type == "LOGIN":

        username = str(message.get("username", "")).strip()

        if not username:
            return {"type": "ERROR", "error": "Username required"}

        session_id, submitted, resumed = storage.create_or_resume_session(
            username,
            message.get("session_id")
        )

        return {
            "type": "ACK",
            "action": "LOGIN",
            "session_id": session_id,
            "resumed": resumed,
            "submitted": submitted,
            "remaining_seconds": remaining_seconds()
        }

    session_id = message.get("session_id")

    if not session_id or storage.session_status(session_id) is None:
        return {"type": "ERROR", "error": "Invalid session"}

    submitted = storage.session_status(session_id)

    # SAVE
    if request_type == "SAVE":

        if submitted:
            return {"type": "ERROR", "error": "Exam already submitted"}

        question_id = str(message.get("question_id", ""))
        answer = message.get("answer")
        client_seq = message.get("client_seq")

        if not question_id or not isinstance(answer, str):
            return {"type": "ERROR", "error": "Invalid answer"}

        if not isinstance(client_seq, int) or client_seq < 0:
            return {"type": "ERROR", "error": "Invalid sequence number"}

        saved = storage.save_answer(
            session_id,
            question_id,
            answer,
            client_seq
        )

        return {
            "type": "ACK",
            "action": "SAVE",
            "question_id": question_id,
            **saved,
            "remaining_seconds": remaining_seconds()
        }

    # GET PAPER
    if request_type == "GET_PAPER":

        return {
            "type": "ACK",
            "action": "GET_PAPER",
            "paper": [
                {
                    "question_id": "Q1",
                    "text": "Sample question 1"
                },
                {
                    "question_id": "Q2",
                    "text": "Sample question 2"
                }
            ],
            "remaining_seconds": remaining_seconds()
        }

    # HEARTBEAT
    if request_type == "HEARTBEAT":

        return {
            "type": "ACK",
            "action": "HEARTBEAT",
            "remaining_seconds": remaining_seconds()
        }

    # RESUME
    if request_type == "RESUME":

        return {
            "type": "ACK",
            "action": "RESUME",
            "answers": storage.get_answers(session_id),
            "submitted": submitted,
            "remaining_seconds": remaining_seconds()
        }

    # SUBMIT
    if request_type == "SUBMIT":

        storage.mark_submitted(session_id)

        return {
            "type": "ACK",
            "action": "SUBMIT",
            "remaining_seconds": remaining_seconds()
        }

    return {
        "type": "ERROR",
        "error": "Unknown request"
    }