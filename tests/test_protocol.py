import socket
import threading

from app.protocol import send_message, receive_message


def test_message():
    sender, receiver = socket.socketpair()

    message = {
        "type": "HEARTBEAT",
        "session_id": "12345"
    }

    thread = threading.Thread(
        target=send_message,
        args=(sender, message)
    )

    thread.start()

    received = receive_message(receiver)

    thread.join()

    assert received == message

    sender.close()
    receiver.close()

    print("Protocol test passed!")


if __name__ == "__main__":
    test_message()