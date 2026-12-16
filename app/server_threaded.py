"""V1 Concurrency Model: Thread-per-connection TCP exam server (default port 9000)."""

import argparse
import os
import signal
import socket
import threading

from . import storage
from .common import (
    IDLE_TIMEOUT,
    MAX_CONNECTIONS,
    MAX_CONNECTIONS_PER_IP,
    RATE_LIMIT_BURST,
    RATE_LIMIT_RPS,
    READ_TIMEOUT,
    handle_request,
)
from .protocol import ProtocolError, receive_message, send_message
from .security import ConnectionTracker, TokenBucketRateLimiter, configure_tcp_socket

HOST = os.getenv("EXAM_HOST", "0.0.0.0")
PORT = int(os.getenv("EXAM_THREADED_PORT", "9000"))
BACKLOG = int(os.getenv("EXAM_BACKLOG", "2048"))


class ThreadedExamServer:
    """Thread-per-connection TCP server with admission control and graceful shutdown."""

    def __init__(
        self,
        host=HOST,
        port=PORT,
        backlog=BACKLOG,
        max_connections=MAX_CONNECTIONS,
        max_per_ip=MAX_CONNECTIONS_PER_IP,
        idle_timeout=IDLE_TIMEOUT,
        read_timeout=READ_TIMEOUT,
        rate_limit_rps=RATE_LIMIT_RPS,
        rate_limit_burst=RATE_LIMIT_BURST,
    ):
        self.host = host
        self.port = int(port)
        self.backlog = int(backlog)
        self.idle_timeout = float(idle_timeout)
        self.read_timeout = float(read_timeout)
        self.rate_limit_rps = float(rate_limit_rps)
        self.rate_limit_burst = float(rate_limit_burst)

        self.tracker = ConnectionTracker(
            max_connections=max_connections,
            max_per_ip=max_per_ip,
        )
        self._stop_event = threading.Event()
        self._server_socket = None
        self._clients_lock = threading.Lock()
        self._active_sockets = set()
        self._worker_threads = set()
        self.bound_port = None

    def _register_client(self, sock, thread):
        with self._clients_lock:
            self._active_sockets.add(sock)
            self._worker_threads.add(thread)

    def _unregister_client(self, sock, thread):
        with self._clients_lock:
            self._active_sockets.discard(sock)
            self._worker_threads.discard(thread)

    def handle_client(self, client_socket, address):
        peer_ip = address[0] if address else "unknown"
        current_thread = threading.current_thread()
        self._register_client(client_socket, current_thread)
        configure_tcp_socket(client_socket)
        limiter = TokenBucketRateLimiter(
            rate=self.rate_limit_rps,
            burst=self.rate_limit_burst,
        )

        try:
            while not self._stop_event.is_set():
                request = receive_message(
                    client_socket,
                    idle_timeout=self.idle_timeout,
                    message_timeout=self.read_timeout,
                )

                if not limiter.allow():
                    self.tracker.record_rate_limit()
                    send_message(
                        client_socket,
                        {"type": "ERROR", "error": "Rate limit exceeded"},
                    )
                    continue

                response = handle_request(request)
                send_message(client_socket, response)
        except TimeoutError:
            self.tracker.record_timeout()
        except (ConnectionError, OSError):
            pass
        except ProtocolError as exc:
            try:
                send_message(client_socket, {"type": "ERROR", "error": str(exc)})
            except OSError:
                pass
        except Exception as exc:
            print(f"[ThreadedServer] Unexpected error for {peer_ip}: {exc}")
            try:
                send_message(client_socket, {"type": "ERROR", "error": "Internal server error"})
            except OSError:
                pass
        finally:
            try:
                client_socket.close()
            except OSError:
                pass
            self._unregister_client(client_socket, current_thread)
            self.tracker.release(peer_ip)

    def start(self, ready_event=None):
        """Bind, listen, and serve until stop() is called."""
        storage.initialize_database()

        server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        server.bind((self.host, self.port))
        server.listen(self.backlog)
        server.settimeout(1.0)
        self._server_socket = server
        self.bound_port = server.getsockname()[1]

        if ready_event is not None:
            ready_event.set()
        print(
            f"Threaded server listening on {self.host}:{self.bound_port} "
            f"(backlog={self.backlog}, max_conn={self.tracker.max_connections}, "
            f"max_per_ip={self.tracker.max_per_ip})"
        )

        try:
            while not self._stop_event.is_set():
                try:
                    client_socket, address = server.accept()
                except socket.timeout:
                    continue
                except OSError:
                    break

                peer_ip = address[0] if address else "unknown"
                allowed, _reason = self.tracker.acquire(peer_ip)
                if not allowed:
                    try:
                        client_socket.close()
                    except OSError:
                        pass
                    continue

                thread = threading.Thread(
                    target=self.handle_client,
                    args=(client_socket, address),
                    daemon=True,
                )
                try:
                    thread.start()
                except Exception as exc:
                    print(f"[ThreadedServer] Failed to spawn worker thread: {exc}")
                    self.tracker.release(peer_ip)
                    try:
                        client_socket.close()
                    except OSError:
                        pass
        finally:
            self.stop()

    def stop(self):
        """Signal shutdown, close listening/client sockets, and join worker threads."""
        if self._stop_event.is_set() and self._server_socket is None:
            return
        self._stop_event.set()

        srv = self._server_socket
        self._server_socket = None
        if srv is not None:
            try:
                srv.close()
            except OSError:
                pass

        with self._clients_lock:
            sockets = list(self._active_sockets)
            threads = list(self._worker_threads)

        for sock in sockets:
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                sock.close()
            except OSError:
                pass

        current = threading.current_thread()
        for thread in threads:
            if thread is not current and thread.is_alive():
                thread.join(timeout=2.0)


def start_server(args=None):
    parser = argparse.ArgumentParser(description="Threaded Online Exam TCP Server")
    parser.add_argument("--host", default=HOST)
    parser.add_argument("--port", type=int, default=PORT)
    parser.add_argument("--backlog", type=int, default=BACKLOG)
    parser.add_argument("--max-connections", type=int, default=MAX_CONNECTIONS)
    parser.add_argument("--max-per-ip", type=int, default=MAX_CONNECTIONS_PER_IP)
    parser.add_argument("--idle-timeout", type=float, default=IDLE_TIMEOUT)
    parser.add_argument("--read-timeout", type=float, default=READ_TIMEOUT)
    parsed = parser.parse_args(args)

    server = ThreadedExamServer(
        host=parsed.host,
        port=parsed.port,
        backlog=parsed.backlog,
        max_connections=parsed.max_connections,
        max_per_ip=parsed.max_per_ip,
        idle_timeout=parsed.idle_timeout,
        read_timeout=parsed.read_timeout,
    )

    def _handle_signal(_signum, _frame):
        print("\nStopping threaded server...")
        server.stop()

    if threading.current_thread() is threading.main_thread():
        signal.signal(signal.SIGINT, _handle_signal)
        signal.signal(signal.SIGTERM, _handle_signal)

    try:
        server.start()
    except KeyboardInterrupt:
        print("\nStopping threaded server...")
        server.stop()
    finally:
        storage.close_storage()


if __name__ == "__main__":
    start_server()
