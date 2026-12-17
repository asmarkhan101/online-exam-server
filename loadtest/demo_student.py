"""Interactive 1-student walkthrough script for the 10-minute live demonstration."""

import argparse
import socket

from app.protocol import receive_message, send_message


def main():
    parser = argparse.ArgumentParser(description="Live Demo Student Lifecycle")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=9001)
    parser.add_argument("--username", default="demo_student_01")
    args = parser.parse_args()

    print(f"1. Connecting to {args.host}:{args.port} and logging in as {args.username}...")
    with socket.create_connection((args.host, args.port), timeout=5.0) as sock:
        send_message(sock, {"type": "LOGIN", "username": args.username, "client_seq": 1})
        login_ack = receive_message(sock)
        print("   LOGIN ACK:", login_ack)
        sid = login_ack["session_id"]

        print("2. Downloading exam paper (GET_PAPER)...")
        send_message(sock, {"type": "GET_PAPER", "session_id": sid, "client_seq": 2})
        paper_ack = receive_message(sock)
        print(f"   Received {len(paper_ack['paper'])} questions; remaining={paper_ack['remaining_seconds']}s")

        print("3. Saving answer Q1='B' (client_seq=3) and testing stale seq=1...")
        send_message(sock, {"type": "SAVE", "session_id": sid, "question_id": "Q1", "answer": "B", "client_seq": 3})
        print("   SAVE ACK:", receive_message(sock))
        send_message(sock, {"type": "SAVE", "session_id": sid, "question_id": "Q1", "answer": "A", "client_seq": 1})
        print("   STALE SAVE ACK:", receive_message(sock))

        print("4. Sending HEARTBEAT...")
        send_message(sock, {"type": "HEARTBEAT", "session_id": sid, "client_seq": 4})
        print("   HEARTBEAT ACK:", receive_message(sock))

    print("5. Simulated TCP disconnect! Reconnecting and sending RESUME...")
    with socket.create_connection((args.host, args.port), timeout=5.0) as sock:
        send_message(sock, {"type": "LOGIN", "username": args.username, "session_id": sid, "client_seq": 5})
        print("   RECONNECT LOGIN ACK:", receive_message(sock))
        send_message(sock, {"type": "RESUME", "session_id": sid, "client_seq": 6})
        print("   RESUME ACK:", receive_message(sock))

        print("6. Submitting exam (SUBMIT) and verifying post-submit lock...")
        send_message(sock, {"type": "SUBMIT", "session_id": sid, "client_seq": 7})
        print("   SUBMIT ACK:", receive_message(sock))
        send_message(sock, {"type": "SAVE", "session_id": sid, "question_id": "Q2", "answer": "C", "client_seq": 8})
        print("   POST-SUBMIT SAVE:", receive_message(sock))


if __name__ == "__main__":
    main()
