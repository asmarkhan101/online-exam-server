import socket
import threading

from . import storage
from .protocol import send_message, receive_message
from .common import handle_request

HOST = "0.0.0.0"
PORT = 9000

MAX_CONNECTIONS = 2500

connection_slots = threading.BoundedSemaphore(MAX_CONNECTIONS)


def handle_client(client_socket, address):

    print("Client connected:", address)

    client_socket.settimeout(45)

    try:

        while True:

            request = receive_message(client_socket)

            response = handle_request(request)

            send_message(client_socket, response)

    except (ConnectionError, socket.timeout):

        print("Client disconnected:", address)

    except Exception as error:

        print("Error:", error)

    finally:

        client_socket.close()

        connection_slots.release()


def start_server():

    storage.initialize_database()

    server = socket.socket(
        socket.AF_INET,
        socket.SOCK_STREAM
    )

    server.setsockopt(
        socket.SOL_SOCKET,
        socket.SO_REUSEADDR,
        1
    )

    server.bind((HOST, PORT))

    server.listen(2048)

    print("Threaded server running on port", PORT)

    try:

        while True:

            client_socket, address = server.accept()

            if not connection_slots.acquire(blocking=False):
                client_socket.close()
                continue

            thread = threading.Thread(
                target=handle_client,
                args=(client_socket, address),
                daemon=True
            )

            thread.start()

    except KeyboardInterrupt:
        print("Server stopped")

    finally:
        server.close()


if __name__ == "__main__":
    start_server()