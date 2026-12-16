"""V3 Concurrency Model: Event-driven asyncio TCP exam server (default port 9001)."""

import argparse
import asyncio
from concurrent.futures import ThreadPoolExecutor
import os
import signal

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
from .protocol import ProtocolError, async_receive_message, async_send_message
from .security import ConnectionTracker, TokenBucketRateLimiter, configure_tcp_socket

HOST = os.getenv("EXAM_HOST", "0.0.0.0")
PORT = int(os.getenv("EXAM_ASYNC_PORT", "9001"))
BACKLOG = int(os.getenv("EXAM_BACKLOG", "2048"))
EXECUTOR_WORKERS = int(os.getenv("EXAM_ASYNC_EXECUTOR_WORKERS", "64"))


class AsyncExamServer:
    """Event-driven asyncio TCP server offloading storage work to a bounded pool."""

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
        executor_workers=EXECUTOR_WORKERS,
    ):
        self.host = host
        self.port = int(port)
        self.backlog = int(backlog)
        self.idle_timeout = float(idle_timeout)
        self.read_timeout = float(read_timeout)
        self.rate_limit_rps = float(rate_limit_rps)
        self.rate_limit_burst = float(rate_limit_burst)
        self.executor_workers = int(executor_workers)

        self.tracker = ConnectionTracker(
            max_connections=max_connections,
            max_per_ip=max_per_ip,
        )
        self._server = None
        self._read_executor = None
        self._write_executor = None
        self._active_writers = set()
        self._stop_event = None
        self.bound_port = None

    async def handle_client(self, reader, writer):
        peer = writer.get_extra_info("peername")
        peer_ip = peer[0] if peer else "unknown"

        allowed, _reason = self.tracker.acquire(peer_ip)
        if not allowed:
            writer.close()
            try:
                await writer.wait_closed()
            except Exception:
                pass
            return

        self._active_writers.add(writer)
        configure_tcp_socket(writer.get_extra_info("socket"))
        limiter = TokenBucketRateLimiter(
            rate=self.rate_limit_rps,
            burst=self.rate_limit_burst,
        )
        loop = asyncio.get_running_loop()

        try:
            while self._stop_event is None or not self._stop_event.is_set():
                request = await async_receive_message(
                    reader,
                    idle_timeout=self.idle_timeout,
                    message_timeout=self.read_timeout,
                )

                if not limiter.allow():
                    self.tracker.record_rate_limit()
                    await async_send_message(
                        writer,
                        {"type": "ERROR", "error": "Rate limit exceeded"},
                    )
                    continue

                # Run synchronous SQLite operations off the event loop.
                # Separate read and write pools prevent write bursts from starving
                # fast HEARTBEAT / GET_PAPER / RESUME reads.
                req_type = request.get("type") if isinstance(request, dict) else None
                pool = (
                    self._read_executor
                    if req_type in ("HEARTBEAT", "GET_PAPER", "RESUME")
                    else self._write_executor
                )
                response = await loop.run_in_executor(
                    pool,
                    handle_request,
                    request,
                )
                await async_send_message(writer, response)
        except TimeoutError:
            self.tracker.record_timeout()
        except (ConnectionError, OSError, asyncio.CancelledError):
            pass
        except ProtocolError as exc:
            try:
                await async_send_message(writer, {"type": "ERROR", "error": str(exc)})
            except Exception:
                pass
        except Exception as exc:
            print(f"[AsyncServer] Unexpected error for {peer_ip}: {exc}")
            try:
                await async_send_message(
                    writer,
                    {"type": "ERROR", "error": "Internal server error"},
                )
            except Exception:
                pass
        finally:
            self._active_writers.discard(writer)
            writer.close()
            try:
                await writer.wait_closed()
            except Exception:
                pass
            self.tracker.release(peer_ip)

    async def run(self, ready_callback=None):
        """Start asyncio server and serve until stop() is triggered."""
        storage.initialize_database()
        self._stop_event = asyncio.Event()
        self._read_executor = ThreadPoolExecutor(
            max_workers=max(16, self.executor_workers // 2),
            thread_name_prefix="async-db-read",
        )
        self._write_executor = ThreadPoolExecutor(
            max_workers=self.executor_workers,
            thread_name_prefix="async-db-write",
        )

        self._server = await asyncio.start_server(
            self.handle_client,
            self.host,
            self.port,
            backlog=self.backlog,
        )
        sock = self._server.sockets[0]
        self.bound_port = sock.getsockname()[1]

        if ready_callback is not None:
            ready_callback(self.bound_port)

        print(
            f"Async server listening on {self.host}:{self.bound_port} "
            f"(backlog={self.backlog}, max_conn={self.tracker.max_connections}, "
            f"max_per_ip={self.tracker.max_per_ip}, workers={self.executor_workers})"
        )

        try:
            await self._stop_event.wait()
        finally:
            await self.shutdown()

    def request_stop(self):
        if self._stop_event is not None and not self._stop_event.is_set():
            self._stop_event.set()

    async def shutdown(self):
        if self._server is not None:
            self._server.close()
            try:
                await self._server.wait_closed()
            except Exception:
                pass
            self._server = None

        for writer in list(self._active_writers):
            writer.close()
        for writer in list(self._active_writers):
            try:
                await asyncio.wait_for(writer.wait_closed(), timeout=1.0)
            except Exception:
                pass
        self._active_writers.clear()

        if self._read_executor is not None:
            self._read_executor.shutdown(wait=True, cancel_futures=True)
            self._read_executor = None
        if self._write_executor is not None:
            self._write_executor.shutdown(wait=True, cancel_futures=True)
            self._write_executor = None


async def start_server_async(args=None):
    parser = argparse.ArgumentParser(description="Asyncio Online Exam TCP Server")
    parser.add_argument("--host", default=HOST)
    parser.add_argument("--port", type=int, default=PORT)
    parser.add_argument("--backlog", type=int, default=BACKLOG)
    parser.add_argument("--max-connections", type=int, default=MAX_CONNECTIONS)
    parser.add_argument("--max-per-ip", type=int, default=MAX_CONNECTIONS_PER_IP)
    parser.add_argument("--idle-timeout", type=float, default=IDLE_TIMEOUT)
    parser.add_argument("--read-timeout", type=float, default=READ_TIMEOUT)
    parser.add_argument("--executor-workers", type=int, default=EXECUTOR_WORKERS)
    parsed = parser.parse_args(args)

    server = AsyncExamServer(
        host=parsed.host,
        port=parsed.port,
        backlog=parsed.backlog,
        max_connections=parsed.max_connections,
        max_per_ip=parsed.max_per_ip,
        idle_timeout=parsed.idle_timeout,
        read_timeout=parsed.read_timeout,
        executor_workers=parsed.executor_workers,
    )

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, server.request_stop)
        except NotImplementedError:
            pass

    try:
        await server.run()
    finally:
        storage.close_storage()


def start_server(args=None):
    try:
        asyncio.run(start_server_async(args))
    except KeyboardInterrupt:
        print("\nAsync server stopped")


if __name__ == "__main__":
    start_server()
