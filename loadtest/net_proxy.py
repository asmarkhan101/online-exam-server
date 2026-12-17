"""Userspace TCP impairment proxy for simulating network profiles (E6).

Note: This proxy introduces userspace bandwidth pacing, RTT propagation delay,
jitter, and occasional simulated retransmission stalls when kernel root privileges
for `tc netem` are unavailable. It does not drop IP packets at the NIC layer.
"""

import argparse
import asyncio
import random
import time

PROFILES = {
    "campus": {"rate_mbps": 100.0, "delay_ms": 2.0, "jitter_ms": 0.0, "loss_pct": 0.0},
    "hostel": {"rate_mbps": 10.0, "delay_ms": 15.0, "jitter_ms": 2.0, "loss_pct": 0.1},
    "mobile": {"rate_mbps": 2.0, "delay_ms": 60.0, "jitter_ms": 20.0, "loss_pct": 2.0},
}


async def pipe(reader, writer, rate_mbps, one_way_ms, jitter_ms, loss_pct):
    bytes_per_sec = (rate_mbps * 1_000_000.0) / 8.0
    try:
        while True:
            chunk = await reader.read(8192)
            if not chunk:
                break
            delay_s = max(0.0, (one_way_ms + random.uniform(-jitter_ms, jitter_ms)) / 1000.0)
            if bytes_per_sec > 0:
                delay_s += len(chunk) / bytes_per_sec
            if loss_pct > 0 and random.random() * 100.0 < loss_pct:
                # Simulate TCP retransmission RTO / fast-retransmit delay penalty.
                delay_s += max(0.05, (one_way_ms * 3.0) / 1000.0)
            if delay_s > 0:
                await asyncio.sleep(delay_s)
            writer.write(chunk)
            await writer.drain()
    except (ConnectionError, OSError, asyncio.CancelledError):
        pass
    finally:
        try:
            writer.close()
        except Exception:
            pass


async def handle_proxy_client(client_reader, client_writer, target_host, target_port, profile):
    one_way_ms = profile["delay_ms"] / 2.0
    one_way_jitter = profile["jitter_ms"] / 2.0
    try:
        server_reader, server_writer = await asyncio.open_connection(target_host, target_port)
    except OSError:
        client_writer.close()
        return

    t1 = asyncio.create_task(
        pipe(client_reader, server_writer, profile["rate_mbps"], one_way_ms, one_way_jitter, profile["loss_pct"])
    )
    t2 = asyncio.create_task(
        pipe(server_reader, client_writer, profile["rate_mbps"], one_way_ms, one_way_jitter, profile["loss_pct"])
    )
    await asyncio.gather(t1, t2, return_exceptions=True)


async def start_proxy(listen_host, listen_port, target_host, target_port, profile_name):
    profile = PROFILES[profile_name]
    server = await asyncio.start_server(
        lambda r, w: handle_proxy_client(r, w, target_host, target_port, profile),
        listen_host,
        listen_port,
        backlog=2048,
    )
    print(
        f"Network proxy ({profile_name}) {listen_host}:{listen_port} -> "
        f"{target_host}:{target_port} {profile}"
    )
    async with server:
        await server.serve_forever()


def main():
    parser = argparse.ArgumentParser(description="Userspace TCP Network Impairment Proxy")
    parser.add_argument("--listen-host", default="127.0.0.1")
    parser.add_argument("--listen-port", type=int, default=9101)
    parser.add_argument("--target-host", default="127.0.0.1")
    parser.add_argument("--target-port", type=int, default=9001)
    parser.add_argument("--profile", default="campus", choices=list(PROFILES.keys()))
    args = parser.parse_args()
    try:
        asyncio.run(
            start_proxy(args.listen_host, args.listen_port, args.target_host, args.target_port, args.profile)
        )
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
