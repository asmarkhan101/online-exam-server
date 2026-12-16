"""Length-prefixed JSON over TCP framing for both threaded and asyncio servers.

Wire format:
    [4-byte unsigned big-endian payload length (!I)] + [UTF-8 JSON object bytes]
"""

import asyncio
import json
import os
import socket
import struct
import time

HEADER_SIZE = 4
MAX_MESSAGE_SIZE = int(os.getenv("EXAM_MAX_MESSAGE_SIZE", str(1024 * 1024)))


class ProtocolError(ValueError):
    """Base error for framing, size-limit, encoding, and JSON validation errors."""


class MessageTooLargeError(ProtocolError):
    """Raised when an incoming or outgoing frame exceeds MAX_MESSAGE_SIZE."""


class InvalidMessageError(ProtocolError):
    """Raised when a frame length is zero, UTF-8 decoding fails, or JSON is invalid."""


def encode_message(message, max_size=MAX_MESSAGE_SIZE):
    """Serialize a dict message into a 4-byte length-prefixed UTF-8 JSON frame."""
    if not isinstance(message, dict):
        raise InvalidMessageError("Outgoing message must be a dictionary")

    payload = json.dumps(
        message,
        separators=(",", ":"),
        ensure_ascii=False,
    ).encode("utf-8")

    if not payload:
        raise InvalidMessageError("Message payload cannot be empty")
    if len(payload) > max_size:
        raise MessageTooLargeError(
            f"Message size {len(payload)} exceeds limit {max_size}"
        )

    return struct.pack("!I", len(payload)) + payload


def decode_payload(payload):
    """Decode UTF-8 bytes into a JSON object (dict) with strict validation."""
    try:
        text = payload.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise InvalidMessageError("Payload is not valid UTF-8") from exc

    try:
        obj = json.loads(text)
    except json.JSONDecodeError as exc:
        raise InvalidMessageError(f"Malformed JSON payload: {exc.msg}") from exc

    if not isinstance(obj, dict):
        raise InvalidMessageError("Message must be a JSON object")

    return obj


def validate_length(length, max_size=MAX_MESSAGE_SIZE):
    """Validate decoded 4-byte frame length before allocating payload buffers."""
    if length <= 0:
        raise InvalidMessageError("Message length must be positive")
    if length > max_size:
        raise MessageTooLargeError(
            f"Message length {length} exceeds maximum {max_size}"
        )


def send_all(sock, data):
    """Write all bytes to a blocking socket, explicitly handling partial TCP writes."""
    view = memoryview(data)
    total_sent = 0
    total_len = len(view)

    while total_sent < total_len:
        try:
            sent = sock.send(view[total_sent:])
        except InterruptedError:
            continue
        if sent == 0:
            raise ConnectionError("Socket connection broken during send")
        total_sent += sent


def send_message(sock, message, max_size=MAX_MESSAGE_SIZE):
    """Frame and send a single JSON message over a blocking socket."""
    frame = encode_message(message, max_size=max_size)
    send_all(sock, frame)


def _remaining_timeout(deadline):
    """Return seconds remaining until deadline, or raise TimeoutError if expired."""
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError("Timed out waiting for complete message")
    return remaining


def receive_exactly(sock, size, deadline=None):
    """Read exactly `size` bytes from a socket, handling partial TCP reads."""
    if size == 0:
        return b""

    chunks = bytearray()
    while len(chunks) < size:
        if deadline is not None:
            sock.settimeout(_remaining_timeout(deadline))
        try:
            chunk = sock.recv(size - len(chunks))
        except InterruptedError:
            continue
        except socket.timeout as exc:
            raise TimeoutError("Timed out reading from socket") from exc

        if not chunk:
            raise ConnectionError("Peer disconnected")
        chunks.extend(chunk)

    return bytes(chunks)


def receive_message(
    sock,
    max_size=MAX_MESSAGE_SIZE,
    idle_timeout=None,
    message_timeout=None,
):
    """Receive one complete framed JSON message from a blocking socket.

    Args:
        sock: Connected blocking socket (or socket-like object).
        max_size: Maximum allowed payload length in bytes.
        idle_timeout: Seconds to wait for the first byte of the next message.
        message_timeout: Maximum total seconds allowed to finish reading a started
            message (defends against Slowloris partial-frame attacks).
    """
    original_timeout = sock.gettimeout() if hasattr(sock, "gettimeout") else None
    try:
        # Wait for the very first byte using idle_timeout so idle clients stay connected.
        if idle_timeout is not None:
            sock.settimeout(idle_timeout)

        first_byte = b""
        while not first_byte:
            try:
                first_byte = sock.recv(1)
            except InterruptedError:
                continue
            except socket.timeout as exc:
                raise TimeoutError("Idle timeout waiting for message") from exc
            if not first_byte:
                raise ConnectionError("Peer disconnected")

        # Once a frame starts arriving, enforce a strict total-frame deadline.
        deadline = (
            time.monotonic() + message_timeout
            if message_timeout is not None
            else None
        )

        rest_of_header = receive_exactly(sock, HEADER_SIZE - 1, deadline=deadline)
        header = first_byte + rest_of_header
        length = struct.unpack("!I", header)[0]
        validate_length(length, max_size=max_size)

        payload = receive_exactly(sock, length, deadline=deadline)
        return decode_payload(payload)
    finally:
        if hasattr(sock, "settimeout"):
            try:
                sock.settimeout(original_timeout)
            except OSError:
                pass


async def async_send_message(writer, message, max_size=MAX_MESSAGE_SIZE):
    """Frame and send a single JSON message over an asyncio StreamWriter."""
    frame = encode_message(message, max_size=max_size)
    writer.write(frame)
    await writer.drain()


async def _async_read_rest_of_message(reader, first_byte, max_size):
    """Read the remaining 3 header bytes and payload bytes asynchronously."""
    rest_of_header = await reader.readexactly(HEADER_SIZE - 1)
    header = first_byte + rest_of_header
    length = struct.unpack("!I", header)[0]
    validate_length(length, max_size=max_size)
    payload = await reader.readexactly(length)
    return decode_payload(payload)


async def async_receive_message(
    reader,
    max_size=MAX_MESSAGE_SIZE,
    idle_timeout=None,
    message_timeout=None,
):
    """Receive one complete framed JSON message from an asyncio StreamReader."""
    try:
        if idle_timeout is not None:
            first_byte = await asyncio.wait_for(
                reader.readexactly(1),
                timeout=idle_timeout,
            )
        else:
            first_byte = await reader.readexactly(1)
    except asyncio.IncompleteReadError as exc:
        raise ConnectionError("Peer disconnected") from exc
    except asyncio.TimeoutError as exc:
        raise TimeoutError("Idle timeout waiting for message") from exc

    try:
        coro = _async_read_rest_of_message(reader, first_byte, max_size)
        if message_timeout is not None:
            return await asyncio.wait_for(coro, timeout=message_timeout)
        return await coro
    except asyncio.IncompleteReadError as exc:
        raise ConnectionError("Peer disconnected mid-message") from exc
    except asyncio.TimeoutError as exc:
        raise TimeoutError("Timed out waiting for complete message") from exc
