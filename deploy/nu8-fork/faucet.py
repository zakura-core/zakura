"""The NU8 fork's web faucet: an HTTP endpoint behind Caddy that pays a fixed amount.

`nu8fork.py faucet` serves it on the loopback `[faucet] listen` address, and Caddy
passes `https://<host>/v1/faucet` to it. Limits keep one caller from draining it or
loading the node: each client IP (an IPv6 /64) and each address gets one payment per
cooldown and a few an hour, all callers share an hourly cap, and payments run one at a
time. A failed payment counts against no limit.
"""

from __future__ import annotations

import collections
import ipaddress
import json
import re
import threading
import time
from http.server import BaseHTTPRequestHandler
from typing import Callable

from httpd import BoundedHTTPServer

MAX_BODY = 1024


def address_pattern(pq_hrp: str) -> re.Pattern:
    """A test network's base58 transparent address (`tm…` or `t2…`), or a PQ address
    with the network's human-readable part (`tutest` or `turegtest`)."""
    return re.compile(rf"t[m2][1-9A-HJ-NP-Za-km-z]{{33}}|{pq_hrp}1[02-9ac-hj-np-z]{{20,200}}")


def client_key(ip: str) -> str:
    """The rate-limit key for a client IP: the IPv4 address, or the IPv6 /64, since
    one IPv6 host can use every address in its /64."""
    address = ipaddress.ip_address(ip)
    if address.version == 4:
        return str(address)
    if address.ipv4_mapped:
        return str(address.ipv4_mapped)
    return str(ipaddress.ip_network(f"{address}/64", strict=False))


class Limiter:
    """Per-key cooldowns and hourly caps, and a cap shared by all keys. Only granted
    payments are stored, so memory stays bounded by the shared cap."""

    def __init__(self, cooldown_seconds: float, per_key_hour: int, per_hour: int):
        self.cooldown = cooldown_seconds
        self.per_key_hour = per_key_hour
        self.per_hour = per_hour
        self.grants: dict[str, collections.deque[float]] = {}
        self.recent: collections.deque[float] = collections.deque()

    def take(self, keys: list[str], now: float) -> float:
        """Grants a payment to every key and returns 0, or returns the seconds until
        the caller may try again without granting anything."""
        for times in (self.recent, *self.grants.values()):
            while times and now - times[0] >= 3600:
                times.popleft()
        self.grants = {key: times for key, times in self.grants.items() if times}
        waits = [0.0]
        for times in (self.grants[key] for key in keys if key in self.grants):
            waits.append(self.cooldown - (now - times[-1]))
            if len(times) >= self.per_key_hour:
                waits.append(3600 - (now - times[0]))
        if len(self.recent) >= self.per_hour:
            waits.append(3600 - (now - self.recent[0]))
        if max(waits) > 0:
            return max(waits)
        for key in keys:
            self.grants.setdefault(key, collections.deque()).append(now)
        self.recent.append(now)
        return 0

    def refund(self, keys: list[str]) -> None:
        """Takes back the latest grant to `keys`, for a payment that failed."""
        for key in keys:
            self.grants[key].pop()
        self.recent.pop()


class Faucet:
    """Checks a request against the limits and pays it through `pay(address, value)`,
    which returns the payment's txid. `pq_hrp` names the network's PQ addresses."""

    def __init__(self, settings: dict, pay: Callable[[str, int], str], pq_hrp: str):
        self.address = address_pattern(pq_hrp)
        self.hint = f"tm…, t2… or {pq_hrp}1…"
        self.value = settings["value"]
        self.limiter = Limiter(settings["cooldown_minutes"] * 60,
                               settings["per_client_per_hour"], settings["per_hour"])
        self.pay = pay
        # Held for the whole payment. Callers that find it taken are turned away at
        # once, so a slow payment never parks a queue of request threads behind it.
        self.paying = threading.Lock()

    def info(self) -> dict:
        return {"value": self.value, "cooldownMinutes": self.limiter.cooldown / 60,
                "perClientPerHour": self.limiter.per_key_hour, "perHour": self.limiter.per_hour,
                "usage": f'POST {{"address": "<{self.hint} address>"}}'}

    def request(self, ip: str, address: str, now: float) -> tuple[int, dict]:
        """Returns the HTTP status and JSON body for one payment request."""
        if not isinstance(address, str) or not self.address.fullmatch(address):
            return 400, {"error": f"expected a {self.hint} address"}
        if not self.paying.acquire(blocking=False):
            return 503, {"error": "busy with another payment, try again in a few seconds",
                         "retryAfterSeconds": 5}
        try:
            keys = [client_key(ip), address]
            wait = self.limiter.take(keys, now)
            if wait:
                retry = f"{int(wait) + 1} s" if wait < 120 else f"{wait / 60:.0f} min"
                return 429, {"error": f"try again in {retry}",
                             "retryAfterSeconds": int(wait) + 1}
            try:
                txid = self.pay(address, self.value)
            except Exception as error:  # noqa: BLE001 - the caller sees the reason
                self.limiter.refund(keys)
                return 502, {"error": f"payment failed: {str(error)[-300:]}"}
        finally:
            self.paying.release()
        return 200, {"txid": txid, "value": self.value}


def serve(listen: str, faucet: Faucet) -> None:
    """Serves the faucet on `listen` until killed. Only Caddy reaches this address, and
    Caddy sets X-Forwarded-For to the client's IP, ignoring any the client sent."""

    class Handler(BaseHTTPRequestHandler):
        # Socket timeout, so a stalled connection frees its slot.
        timeout = 10

        def reply(self, status: int, body: dict | None = None) -> None:
            data = json.dumps(body).encode() if body is not None else b""
            self.send_response(status)
            self.send_header("Access-Control-Allow-Origin", "*")
            self.send_header("Access-Control-Allow-Methods", "GET, POST")
            self.send_header("Access-Control-Allow-Headers", "Content-Type")
            self.send_header("Cache-Control", "no-store")
            if body is not None:
                self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def do_OPTIONS(self) -> None:  # noqa: N802 - http.server's naming
            self.reply(204)

        def do_GET(self) -> None:  # noqa: N802
            self.reply(200, faucet.info())

        def do_POST(self) -> None:  # noqa: N802
            length = int(self.headers.get("Content-Length") or 0)
            if not 0 < length <= MAX_BODY:
                return self.reply(400, {"error": "expected a small JSON body"})
            try:
                address = json.loads(self.rfile.read(length)).get("address")
            except (ValueError, AttributeError):
                return self.reply(400, {"error": "expected a JSON body"})
            forwarded = self.headers.get("X-Forwarded-For", "")
            ip = forwarded.split(",")[-1].strip() or self.client_address[0]
            status, body = faucet.request(ip, address, time.monotonic())
            print(f"{status} {body}", flush=True)
            self.reply(status, body)

        def log_message(self, format: str, *args) -> None:  # noqa: A002
            pass

    host, port = listen.rsplit(":", 1)
    BoundedHTTPServer((host, int(port)), Handler).serve_forever()
