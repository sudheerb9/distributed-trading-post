# messaging.py
#
# Tiny shared utilities: NDJSON over raw TCP. Lifted nearly verbatim from HW4 because
# it was the simplest wire format that worked, and we want to keep this file small so
# every other module can depend on it without dragging in heavy frameworks.

from __future__ import annotations

import json
import socket
import struct
import time

SOCKET_TIMEOUT = 5.0
CONNECT_RETRY = 3
# SO_LINGER with timeout=0 → RST on close instead of FIN. This avoids stranding
# tens of thousands of sockets in TIME_WAIT during long hot loops, which would
# eventually exhaust macOS's ephemeral port pool (~16k by default) and start
# making future connect() calls fail until 60s passes. We don't need clean FIN
# semantics for any of our short-lived NDJSON transactions.
_LINGER_PAYLOAD = struct.pack("ii", 1, 0)


def disable_time_wait(sock: socket.socket) -> None:
    try:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, _LINGER_PAYLOAD)
    except (OSError, AttributeError):
        pass


_disable_time_wait = disable_time_wait  # backward-compat alias


def send_msg(sock: socket.socket, obj: dict) -> None:
    sock.sendall((json.dumps(obj) + "\n").encode())


def recv_msg(sock: socket.socket) -> dict | None:
    # Read exactly one NDJSON message off the stream, or return None on EOF/timeout/parse-fail.
    buf = b""
    while True:
        try:
            chunk = sock.recv(4096)
        except socket.timeout:
            return None
        except OSError:
            return None
        if not chunk:
            return None
        buf += chunk
        while b"\n" in buf:
            line, buf = buf.split(b"\n", 1)
            if not line.strip():
                continue
            try:
                return json.loads(line.decode())
            except json.JSONDecodeError:
                return None


def connect_to(host: str, port: int, *, timeout: float = SOCKET_TIMEOUT, retries: int = CONNECT_RETRY) -> socket.socket | None:
    for attempt in range(retries):
        try:
            sock = socket.create_connection((host, port), timeout=timeout)
            _disable_time_wait(sock)
            return sock
        except OSError:
            time.sleep(0.05 * (attempt + 1))
    return None


def request_response(host: str, port: int, msg: dict, *, timeout: float = SOCKET_TIMEOUT) -> dict | None:
    # Open connection, send one message, wait for one response, close.
    # Returns the response dict, or None on any failure.
    sock = connect_to(host, port, timeout=timeout)
    if sock is None:
        return None
    try:
        try:
            sock.settimeout(timeout)
        except OSError:
            pass
        send_msg(sock, msg)
        return recv_msg(sock)
    finally:
        try:
            sock.close()
        except Exception:
            pass


def fire_and_forget(host: str, port: int, msg: dict, *, timeout: float = SOCKET_TIMEOUT) -> bool:
    # Open connection, send one message, close. Returns True iff the send did not raise.
    sock = connect_to(host, port, timeout=timeout)
    if sock is None:
        return False
    try:
        try:
            sock.settimeout(timeout)
        except OSError:
            pass
        send_msg(sock, msg)
        return True
    except OSError:
        return False
    finally:
        try:
            sock.close()
        except Exception:
            pass
