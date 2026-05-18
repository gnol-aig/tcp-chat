#!/usr/bin/env python3
"""
Benchmark script for the poll-based TCP chat server (port 9034).

Metrics measured:
  - Connection time (how fast the server accepts a socket)
  - Message latency (round-trip echo time via a relay client)
  - Throughput (messages/sec and MB/s broadcast to N clients)
  - Concurrency (max simultaneous connections before errors)

Usage:
  # Make sure your server is running first:
  #   ./pollserver

  python3 benchmark.py                     # default: all tests, 10 clients
  python3 benchmark.py --host 127.0.0.1 --port 9034
  python3 benchmark.py --clients 50 --messages 500 --msg-size 256
  python3 benchmark.py --test connect      # only run the connection test
  python3 benchmark.py --test latency
  python3 benchmark.py --test throughput
  python3 benchmark.py --test concurrency
"""

import argparse
import socket
import threading
import time
import statistics
import sys
import errno
from dataclasses import dataclass, field
from typing import List, Optional

# ── defaults ──────────────────────────────────────────────────────────────────
DEFAULT_HOST     = "127.0.0.1"
DEFAULT_PORT     = 9034
DEFAULT_CLIENTS  = 10
DEFAULT_MESSAGES = 200
DEFAULT_MSG_SIZE = 64      # bytes
CONNECT_TIMEOUT  = 2.0     # seconds
RECV_TIMEOUT     = 5.0     # seconds


# ── helpers ───────────────────────────────────────────────────────────────────

def make_socket(host: str, port: int, timeout: float = CONNECT_TIMEOUT) -> Optional[socket.socket]:
    """Return a connected TCP socket or None on failure."""
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.settimeout(timeout)
        s.connect((host, port))
        return s
    except OSError:
        return None


def drain(sock: socket.socket, n_bytes: int) -> bytes:
    """Read exactly n_bytes from sock (blocking up to its timeout)."""
    buf = b""
    while len(buf) < n_bytes:
        try:
            chunk = sock.recv(n_bytes - len(buf))
        except socket.timeout:
            break
        if not chunk:
            break
        buf += chunk
    return buf


def print_header(title: str):
    width = 60
    print("\n" + "─" * width)
    print(f"  {title}")
    print("─" * width)


def print_stat(label: str, value: str):
    print(f"  {label:<35} {value}")


# ── test 1: connection time ───────────────────────────────────────────────────

def test_connection_time(host, port, n=50):
    print_header("TEST 1 — Connection Time")
    times = []
    errors = 0

    for _ in range(n):
        t0 = time.perf_counter()
        s = make_socket(host, port)
        t1 = time.perf_counter()
        if s:
            times.append((t1 - t0) * 1000)
            s.close()
        else:
            errors += 1

    if not times:
        print("  ✗ No successful connections.")
        return

    print_stat("Attempts", str(n))
    print_stat("Successful", str(len(times)))
    print_stat("Errors", str(errors))
    print_stat("Min connect time",  f"{min(times):.3f} ms")
    print_stat("Max connect time",  f"{max(times):.3f} ms")
    print_stat("Mean connect time", f"{statistics.mean(times):.3f} ms")
    if len(times) > 1:
        print_stat("Stdev", f"{statistics.stdev(times):.3f} ms")


# ── test 2: round-trip latency ────────────────────────────────────────────────

def test_latency(host, port, n_messages=200, msg_size=64):
    """
    Connect two sockets: sender and receiver.
    Sender sends a message; receiver reads it (the server broadcasts it).
    We measure the time from send() to the last byte arriving at receiver.
    """
    print_header("TEST 2 — Round-Trip Broadcast Latency")

    sender   = make_socket(host, port, timeout=CONNECT_TIMEOUT)
    receiver = make_socket(host, port, timeout=RECV_TIMEOUT)

    if not sender or not receiver:
        print("  ✗ Could not open two connections.")
        for s in [sender, receiver]:
            if s: s.close()
        return

    sender.settimeout(RECV_TIMEOUT)
    receiver.settimeout(RECV_TIMEOUT)

    payload = b"X" * msg_size
    latencies = []

    for _ in range(n_messages):
        t0 = time.perf_counter()
        try:
            sender.sendall(payload)
            got = drain(receiver, msg_size)
        except OSError:
            break
        t1 = time.perf_counter()
        if len(got) == msg_size:
            latencies.append((t1 - t0) * 1000)

    sender.close()
    receiver.close()

    if not latencies:
        print("  ✗ No messages received.")
        return

    print_stat("Messages sent",    str(n_messages))
    print_stat("Messages received", str(len(latencies)))
    print_stat("Message size",     f"{msg_size} B")
    print_stat("Min latency",      f"{min(latencies):.3f} ms")
    print_stat("Max latency",      f"{max(latencies):.3f} ms")
    print_stat("Mean latency",     f"{statistics.mean(latencies):.3f} ms")
    print_stat("Median latency",   f"{statistics.median(latencies):.3f} ms")
    if len(latencies) > 1:
        print_stat("Stdev",        f"{statistics.stdev(latencies):.3f} ms")
    p95 = sorted(latencies)[int(len(latencies) * 0.95)]
    print_stat("p95 latency",      f"{p95:.3f} ms")


# ── test 3: broadcast throughput ─────────────────────────────────────────────

@dataclass
class ReceiverStats:
    received_bytes: int = 0
    received_msgs:  int = 0
    done:           threading.Event = field(default_factory=threading.Event)


def receiver_thread(sock: socket.socket, expected_bytes: int, stats: ReceiverStats):
    buf = b""
    sock.settimeout(RECV_TIMEOUT)
    while len(buf) < expected_bytes:
        try:
            chunk = sock.recv(65536)
        except socket.timeout:
            break
        if not chunk:
            break
        buf += chunk
    stats.received_bytes = len(buf)
    stats.done.set()


def test_throughput(host, port, n_clients=10, n_messages=200, msg_size=64):
    print_header("TEST 3 — Broadcast Throughput")

    sender = make_socket(host, port, timeout=CONNECT_TIMEOUT)
    if not sender:
        print("  ✗ Cannot connect sender.")
        return

    receivers: List[socket.socket] = []
    stats_list: List[ReceiverStats] = []
    threads: List[threading.Thread] = []

    for _ in range(n_clients):
        s = make_socket(host, port, timeout=CONNECT_TIMEOUT)
        if s:
            receivers.append(s)

    actual_receivers = len(receivers)
    if actual_receivers == 0:
        print("  ✗ Could not connect any receivers.")
        sender.close()
        return

    payload      = b"M" * msg_size
    total_bytes  = n_messages * msg_size   # bytes each receiver should get

    # start receiver threads before sending
    for s in receivers:
        st = ReceiverStats()
        stats_list.append(st)
        t = threading.Thread(target=receiver_thread, args=(s, total_bytes, st), daemon=True)
        t.start()
        threads.append(t)

    time.sleep(0.05)   # let threads block on recv

    t0 = time.perf_counter()
    for _ in range(n_messages):
        try:
            sender.sendall(payload)
        except OSError:
            break
    t1 = time.perf_counter()

    # wait for all receivers (up to RECV_TIMEOUT each)
    for t in threads:
        t.join(timeout=RECV_TIMEOUT + 1)

    elapsed = t1 - t0
    sent_bytes = n_messages * msg_size
    total_recv = sum(s.received_bytes for s in stats_list)
    expected_total = sent_bytes * actual_receivers

    sender.close()
    for s in receivers:
        s.close()

    print_stat("Sender messages",    str(n_messages))
    print_stat("Message size",       f"{msg_size} B")
    print_stat("Receiver clients",   str(actual_receivers))
    print_stat("Send elapsed",       f"{elapsed*1000:.1f} ms")
    print_stat("Sender throughput",  f"{sent_bytes/elapsed/1e6:.3f} MB/s  |  {n_messages/elapsed:.0f} msg/s")
    print_stat("Expected total recv",f"{expected_total:,} B")
    print_stat("Actual total recv",  f"{total_recv:,} B")
    delivery = 100 * total_recv / expected_total if expected_total else 0
    print_stat("Delivery ratio",     f"{delivery:.1f}%")


# ── test 4: concurrency / max connections ─────────────────────────────────────

def test_concurrency(host, port, max_clients=200, step=10):
    print_header("TEST 4 — Concurrency (Max Connections)")
    sockets = []
    last_good = 0

    for n in range(step, max_clients + 1, step):
        # open 'step' more sockets
        ok = True
        for _ in range(step):
            s = make_socket(host, port, timeout=CONNECT_TIMEOUT)
            if s:
                sockets.append(s)
            else:
                ok = False
                break

        current = len(sockets)
        status = "✓" if ok else "✗ first failure here"
        print(f"  {current:>4} connections  {status}")

        if not ok:
            break
        last_good = current

    print_stat("\nMax successful connections", str(last_good))

    for s in sockets:
        try:
            s.close()
        except OSError:
            pass


# ── CLI ───────────────────────────────────────────────────────────────────────

def main():
    parser = argparse.ArgumentParser(description="Benchmark for poll TCP chat server")
    parser.add_argument("--host",     default=DEFAULT_HOST)
    parser.add_argument("--port",     type=int, default=DEFAULT_PORT)
    parser.add_argument("--clients",  type=int, default=DEFAULT_CLIENTS,  help="receiver clients for throughput test")
    parser.add_argument("--messages", type=int, default=DEFAULT_MESSAGES, help="messages per latency/throughput test")
    parser.add_argument("--msg-size", type=int, default=DEFAULT_MSG_SIZE, help="payload size in bytes")
    parser.add_argument("--test",     choices=["connect","latency","throughput","concurrency","all"], default="all")
    args = parser.parse_args()

    host, port = args.host, args.port

    # quick reachability check
    probe = make_socket(host, port)
    if not probe:
        print(f"✗ Cannot reach {host}:{port}. Is the server running?")
        sys.exit(1)
    probe.close()

    print(f"\nTarget: {host}:{port}")
    print(f"Config: {args.clients} clients, {args.messages} msgs, {args.msg_size}B payload")

    if args.test in ("connect",     "all"): test_connection_time(host, port)
    if args.test in ("latency",     "all"): test_latency(host, port, args.messages, args.msg_size)
    if args.test in ("throughput",  "all"): test_throughput(host, port, args.clients, args.messages, args.msg_size)
    if args.test in ("concurrency", "all"): test_concurrency(host, port)

    print("\n" + "─" * 60)
    print("  Done.")
    print("─" * 60 + "\n")


if __name__ == "__main__":
    main()
