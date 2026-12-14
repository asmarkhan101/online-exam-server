import json
import struct

def send_message(sock, message):
    """
    Sends a JSON message with a 4-byte length header.
    """
    data = json.dumps(message).encode("utf-8")

    header = struct.pack("!I", len(data))

    sock.sendall(header + data)


def receive_exactly(sock, size):
    """
    Receives exactly the requested number of bytes.
    Handles partial TCP reads.
    """
    data = bytearray()

    while len(data) < size:
        chunk = sock.recv(size - len(data))

        if not chunk:
            raise ConnectionError("Client disconnected")

        data.extend(chunk)

    return bytes(data)


def receive_message(sock):
    """
    Receives one complete JSON message.
    """

    header = receive_exactly(sock, 4)

    message_length = struct.unpack("!I", header)[0]

    if message_length > 1024 * 1024:
        raise ValueError("Message too large")

    data = receive_exactly(sock, message_length)

    return json.loads(data.decode("utf-8"))