"""Tests for TCP message framing, partial I/O, validation, and Slowloris timeouts."""

import asyncio
import json
import socket
import struct
import threading
import time
import unittest

from app.protocol import (
    InvalidMessageError,
    MessageTooLargeError,
    async_receive_message,
    async_send_message,
    encode_message,
    receive_message,
    send_message,
)


class _ChunkedWriteSocket:
    """Fake socket wrapper that accepts only `chunk_size` bytes per send() call."""

    def __init__(self, real_sock, chunk_size=2):
        self._sock = real_sock
        self._chunk_size = chunk_size
        self.send_calls = 0

    def send(self, data):
        self.send_calls += 1
        return self._sock.send(bytes(data[: self._chunk_size]))


class TestProtocol(unittest.TestCase):
    def test_round_trip(self):
        sender, receiver = socket.socketpair()
        try:
            message = {"type": "HEARTBEAT", "session_id": "12345", "client_seq": 3}
            t = threading.Thread(target=send_message, args=(sender, message))
            t.start()
            received = receive_message(receiver)
            t.join()
            self.assertEqual(received, message)
        finally:
            sender.close()
            receiver.close()

    def test_partial_reads_one_byte_at_a_time(self):
        sender, receiver = socket.socketpair()
        try:
            message = {"type": "SAVE", "question_id": "Q1", "answer": "B", "client_seq": 7}
            frame = encode_message(message)

            def drip_sender():
                for idx in range(len(frame)):
                    sender.sendall(frame[idx : idx + 1])
                    time.sleep(0.001)

            t = threading.Thread(target=drip_sender)
            t.start()
            received = receive_message(receiver, idle_timeout=5.0, message_timeout=5.0)
            t.join()
            self.assertEqual(received, message)
        finally:
            sender.close()
            receiver.close()

    def test_partial_writes(self):
        sender, receiver = socket.socketpair()
        try:
            message = {"type": "GET_PAPER", "session_id": "abc", "padding": "x" * 100}
            chunked = _ChunkedWriteSocket(sender, chunk_size=3)
            t = threading.Thread(target=send_message, args=(chunked, message))
            t.start()
            received = receive_message(receiver)
            t.join()
            self.assertEqual(received, message)
            self.assertGreater(chunked.send_calls, 10)
        finally:
            sender.close()
            receiver.close()

    def test_back_to_back_messages_in_single_buffer(self):
        sender, receiver = socket.socketpair()
        try:
            m1 = {"type": "HEARTBEAT", "client_seq": 1}
            m2 = {"type": "HEARTBEAT", "client_seq": 2}
            sender.sendall(encode_message(m1) + encode_message(m2))
            self.assertEqual(receive_message(receiver), m1)
            self.assertEqual(receive_message(receiver), m2)
        finally:
            sender.close()
            receiver.close()

    def test_disconnect_mid_message(self):
        sender, receiver = socket.socketpair()
        try:
            frame = encode_message({"type": "LOGIN", "username": "alice"})
            sender.sendall(frame[:6])
            sender.close()
            with self.assertRaises(ConnectionError):
                receive_message(receiver)
        finally:
            receiver.close()

    def test_zero_length_rejected(self):
        sender, receiver = socket.socketpair()
        try:
            sender.sendall(struct.pack("!I", 0))
            with self.assertRaises(InvalidMessageError):
                receive_message(receiver)
        finally:
            sender.close()
            receiver.close()

    def test_oversized_incoming_and_outgoing_rejected(self):
        with self.assertRaises(MessageTooLargeError):
            encode_message({"type": "SAVE", "answer": "a" * 200}, max_size=64)

        sender, receiver = socket.socketpair()
        try:
            sender.sendall(struct.pack("!I", 9999999))
            with self.assertRaises(MessageTooLargeError):
                receive_message(receiver, max_size=1024)
        finally:
            sender.close()
            receiver.close()

    def test_malformed_json_and_non_dict_rejected(self):
        sender, receiver = socket.socketpair()
        try:
            bad_json = b"{not-valid-json"
            sender.sendall(struct.pack("!I", len(bad_json)) + bad_json)
            with self.assertRaises(InvalidMessageError):
                receive_message(receiver)

            non_dict = json.dumps([1, 2, 3]).encode("utf-8")
            sender.sendall(struct.pack("!I", len(non_dict)) + non_dict)
            with self.assertRaises(InvalidMessageError):
                receive_message(receiver)
        finally:
            sender.close()
            receiver.close()

    def test_slowloris_message_timeout(self):
        sender, receiver = socket.socketpair()
        try:
            frame = encode_message({"type": "LOGIN", "username": "slow"})
            # Send only the first 2 bytes, then stall past message_timeout.
            sender.sendall(frame[:2])
            with self.assertRaises(TimeoutError):
                receive_message(receiver, idle_timeout=2.0, message_timeout=0.15)
        finally:
            sender.close()
            receiver.close()

    def test_async_framing_round_trip(self):
        async def run():
            left, right = socket.socketpair()
            left.setblocking(False)
            right.setblocking(False)
            r_reader, r_writer = await asyncio.open_connection(sock=right)
            l_reader, l_writer = await asyncio.open_connection(sock=left)
            try:
                msg = {"type": "SAVE", "question_id": "Q2", "answer": "C", "client_seq": 5}
                await async_send_message(l_writer, msg)
                got = await async_receive_message(r_reader, idle_timeout=2.0, message_timeout=2.0)
                self.assertEqual(got, msg)
            finally:
                l_writer.close()
                r_writer.close()

        asyncio.run(run())


if __name__ == "__main__":
    unittest.main()
