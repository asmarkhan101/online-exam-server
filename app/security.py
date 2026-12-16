"""Connection admission control, rate limiting, and TCP socket tuning."""

import os
import socket
import threading
import time
from collections import defaultdict


def env_bool(name, default=True):
    raw = os.getenv(name)
    if raw is None:
        return default
    return raw.strip().lower() in ("1", "true", "yes", "on")


class ConnectionTracker:
    """Tracks active connections globally and per client IP for overload defense."""

    def __init__(self, max_connections=2500, max_per_ip=2500):
        self.max_connections = int(max_connections)
        self.max_per_ip = int(max_per_ip)
        self._lock = threading.Lock()
        self._active = 0
        self._per_ip = defaultdict(int)
        self.total_accepted = 0
        self.rejected_global = 0
        self.rejected_per_ip = 0
        self.rate_limited = 0
        self.timeouts = 0

    def acquire(self, ip):
        """Attempt to admit a connection from `ip`. Returns (allowed, reason)."""
        with self._lock:
            if self._active >= self.max_connections:
                self.rejected_global += 1
                return False, "Server connection limit reached"
            if self.max_per_ip > 0 and self._per_ip[ip] >= self.max_per_ip:
                self.rejected_per_ip += 1
                return False, "Per-IP connection limit reached"
            self._active += 1
            self._per_ip[ip] += 1
            self.total_accepted += 1
            return True, None

    def release(self, ip):
        """Release a previously acquired connection slot."""
        with self._lock:
            if self._active > 0:
                self._active -= 1
            count = self._per_ip.get(ip, 0)
            if count <= 1:
                self._per_ip.pop(ip, None)
            else:
                self._per_ip[ip] = count - 1

    def record_rate_limit(self):
        with self._lock:
            self.rate_limited += 1

    def record_timeout(self):
        with self._lock:
            self.timeouts += 1

    @property
    def active_connections(self):
        with self._lock:
            return self._active

    def snapshot(self):
        with self._lock:
            return {
                "active": self._active,
                "unique_ips": len(self._per_ip),
                "total_accepted": self.total_accepted,
                "rejected_global": self.rejected_global,
                "rejected_per_ip": self.rejected_per_ip,
                "rate_limited": self.rate_limited,
                "timeouts": self.timeouts,
            }


class TokenBucketRateLimiter:
    """Lightweight token-bucket rate limiter per client connection."""

    def __init__(self, rate=100.0, burst=200.0):
        self.rate = float(rate)
        self.burst = float(burst)
        self.tokens = float(burst)
        self.last_refill = time.monotonic()

    def allow(self):
        """Consume 1 token if available; returns True if allowed, False if throttled."""
        if self.rate <= 0:
            return True
        now = time.monotonic()
        elapsed = max(0.0, now - self.last_refill)
        self.last_refill = now
        self.tokens = min(self.burst, self.tokens + elapsed * self.rate)
        if self.tokens >= 1.0:
            self.tokens -= 1.0
            return True
        return False


def configure_tcp_socket(sock, nodelay=None, keepalive=None):
    """Apply TCP-level options (TCP_NODELAY and SO_KEEPALIVE) to a connected socket."""
    if sock is None:
        return
    use_nodelay = env_bool("EXAM_TCP_NODELAY", True) if nodelay is None else nodelay
    use_keepalive = env_bool("EXAM_TCP_KEEPALIVE", True) if keepalive is None else keepalive

    try:
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1 if use_nodelay else 0)
    except OSError:
        pass

    try:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1 if use_keepalive else 0)
        if use_keepalive:
            if hasattr(socket, "TCP_KEEPIDLE"):
                sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPIDLE, 30)
            if hasattr(socket, "TCP_KEEPINTVL"):
                sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPINTVL, 10)
            if hasattr(socket, "TCP_KEEPCNT"):
                sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPCNT, 3)
    except OSError:
        pass
