#!/usr/bin/env python3
"""Measure public exchange routes from Linux. No credentials or orders. Python 3.8+."""
import argparse
import base64
import collections
import contextlib
import csv
import datetime as dt
import email.utils
import fcntl
import hashlib
import http.client
import json
import math
import os
from pathlib import Path
import queue
import re
import signal
import socket
import sqlite3
import ssl
import statistics
import struct
import sys
import threading
import time
from typing import NamedTuple


class Target(NamedTuple):
    ws_host: str
    ws_path: str
    http_host: str
    http_path: str
    body: bytes = None


TARGETS = {
    "gate-spot": Target("api.gateio.ws", "/ws/v4/", "api.gateio.ws", "/api/v4/spot/time"),
    "gate-perp": Target("fx-ws.gateio.ws", "/v4/ws/usdt", "fx-api.gateio.ws",
                        "/api/v4/futures/usdt/tickers?contract=BTC_USDT"),
    "bn-spot": Target("stream.binance.com", "/ws", "api.binance.com", "/api/v3/time"),
    "bn-perp": Target("fstream.binance.com", "/public/ws", "fapi.binance.com", "/fapi/v1/time"),
    "lighter": Target("mainnet.zklighter.elliot.ai", "/stream?readonly=true",
                      "mainnet.zklighter.elliot.ai", "/api/v1/orderBookOrders?market_id=1&limit=1"),
    "hyperliquid": Target("api.hyperliquid.xyz", "/ws", "api.hyperliquid.xyz", "/info",
                          b'{"type":"l2Book","coin":"BTC"}'),
    "ondoperps": Target("api.ondoperps.xyz", "/ws", "api.ondoperps.xyz",
                       "/v1/perps/depth?market=BTC-USD.P&depth=10"),
}
# Only public queries on the trading API. Keep Binance market streams separate.
WS_API = {
    "bn-spot": ("ws-api.binance.com", "/ws-api/v3"),
    "bn-perp": ("ws-fapi.binance.com", "/ws-fapi/v1"),
    "lighter": ("mainnet.zklighter.elliot.ai", "/stream"),
    "hyperliquid": ("api.hyperliquid.xyz", "/ws"),
}
PERIOD = {"ws_api": 5, "ws": 2, "ws_api_ping": 10, "ws_ping": 10, "rest": 5, "cold": 60}
DENIED = ("http_400", "http_401", "http_403", "http_418", "http_451")
TIMEOUT = 5
HOME = Path.home() / "latency-runs"
CLOCK = time.monotonic
UTC = dt.timezone.utc


def kinds(name):
    return [k for k in PERIOD if name in WS_API or not k.startswith("ws_api")]


def endpoint(name, kind):
    t = TARGETS[name]
    if kind.startswith("ws_api"):
        return WS_API[name]
    if kind.startswith("ws"):
        return t.ws_host, t.ws_path
    return t.http_host, t.http_path


def iso(ts):
    return dt.datetime.fromtimestamp(ts, UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def ms(start):
    return round((CLOCK() - start) * 1000, 4)


class Failure(Exception):
    def __init__(self, label, retry=0):
        super().__init__(label)
        self.retry = retry


def check_status(response, expected):
    if response.status == expected:
        return
    delay = 0
    retry = response.getheader("Retry-After")
    if retry:
        try:
            delay = int(retry) if retry.isdigit() else email.utils.parsedate_to_datetime(retry).timestamp() - time.time()
        except (ValueError, TypeError, OverflowError):
            pass
    raise Failure("http_%s" % response.status, max(0, delay))


def valid_rest(name, data):
    if name == "gate-perp":
        return bool(isinstance(data, list) and data and isinstance(data[0], dict)
                    and data[0].get("contract") == "BTC_USDT" and "last" in data[0])
    if not isinstance(data, dict):
        return False
    if name == "gate-spot":
        return isinstance(data.get("server_time"), int)
    if name.startswith("bn-"):
        return isinstance(data.get("serverTime"), int)
    if name == "lighter":
        return data.get("code") == 200 and all(isinstance(data.get(k), list) for k in ("asks", "bids"))
    if name == "hyperliquid":
        return data.get("coin") == "BTC" and isinstance(data.get("levels"), list)
    book = data.get("result")
    return (data.get("success") is True and isinstance(book, dict)
            and book.get("market") == "BTC-USD.P" and all(isinstance(book.get(k), list) for k in ("asks", "bids")))


def edge_metadata(response):
    """Extract only coarse routing/cache labels. Never store cookies or request identifiers."""
    header = response.getheader
    cf = re.search(r"-([A-Z]{3})$", header("CF-Ray", "").upper())
    aws = re.fullmatch(r"[A-Z]{3}[0-9]{1,3}-[A-Z][0-9]{1,3}", header("X-Amz-Cf-Pop", "").upper())
    server = header("Server", "").lower()
    provider, pop = "", ""
    if cf or server == "cloudflare":
        provider, pop = "Cloudflare", cf.group(1) if cf else ""
    elif aws or "cloudfront" in header("Via", "").lower() or server == "cloudfront":
        provider, pop = "CloudFront", aws.group() if aws else ""
    cache = header("CF-Cache-Status", "") or header("X-Cache", "")
    token = re.match(r"[A-Z][A-Z_-]{0,31}", cache.upper())
    age = header("Age", "")
    return dict(provider=provider, pop=pop, cache=token.group() if token else "",
                age_s=int(age) if re.fullmatch(r"[0-9]{1,12}", age) else None)


def gateway_timing(row, incoming, outgoing):
    """Use Gate's same-response microsecond interval. TCP and protocol RTT are never subtracted."""
    if not row["target"].startswith("gate-"):
        return
    if incoming is None and outgoing is None:
        row["timing"] = "absent"
        return
    if not all(re.fullmatch(r"[0-9]{16}", str(x)) for x in (incoming, outgoing)):
        row["timing"] = "invalid"
        return
    start, end = int(incoming), int(outgoing)
    row.update(gate_in_us=start, gate_out_us=end)
    if (row["age_s"] or 0) > 0 or row["cache"] in ("HIT", "REFRESHHIT", "REVALIDATED", "STALE", "UPDATING"):
        row["timing"] = "cached"
        return
    inside = (end - start) / 1000
    if not 0 <= inside <= row["rtt_ms"]:
        row["timing"] = "inconsistent"
        return
    row.update(timing="measured", gateway_ms=inside, outside_ms=round(row["rtt_ms"] - inside, 4))


def connect(host, ctx, row):
    """Direct IPv4, using the resolver's first address, like a fresh client."""
    started = CLOCK()
    row["phase"] = "dns"
    addr = socket.getaddrinfo(host, 443, socket.AF_INET, socket.SOCK_STREAM)[0][4]
    row.update(dns_ms=ms(started), peer=addr[0], phase="tcp")
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.settimeout(TIMEOUT)
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        started = CLOCK()
        sock.connect(addr)
        row.update(tcp_ms=ms(started), phase="tls")
        started = CLOCK()
        tls = ctx.wrap_socket(sock, server_hostname=host)
        row["tls_ms"] = ms(started)
        return tls


class Rest:
    def __init__(self, name, ctx):
        self.name, self.ctx = name, ctx
        self.target = TARGETS[name]
        self.conn = None

    @property
    def sock(self):
        return self.conn.sock if self.conn else None

    def close(self):
        if self.conn:
            self.conn.close()
            self.conn = None

    def measure(self, row):
        t = self.target
        if self.conn is None or self.conn.sock is None:
            row["fresh"] = 1
            self.conn = http.client.HTTPSConnection(t.http_host, context=self.ctx, timeout=TIMEOUT)
            self.conn.sock = connect(t.http_host, self.ctx, row)
        c = self.conn
        row.update(peer=c.sock.getpeername()[0], phase="http")
        headers = {"Accept": "application/json", "User-Agent": "exchange-latency/1",
                   "Content-Type": "application/json", "Cache-Control": "no-cache"}
        if self.name == "gate-perp":
            headers["X-Gate-Size-Decimal"] = "1"
        started = CLOCK()
        c.request("POST" if t.body else "GET", t.http_path, body=t.body, headers=headers)
        with c.getresponse() as r:
            row["headers_ms"] = ms(started)
            if r.status != 200:
                row.update(edge_metadata(r))
                check_status(r, 200)
            body = r.read(262145)
            elapsed = ms(started)
            row.update(edge_metadata(r))
        if len(body) > 262144 or not valid_rest(self.name, json.loads(body)):
            raise Failure("bad_response")
        row["rtt_ms"] = elapsed
        gateway_timing(row, r.getheader("X-In-Time"), r.getheader("X-Out-Time"))


# Small RFC 6455 client for uncompressed, bounded heartbeats only.
def frame(opcode, payload):
    if len(payload) > 125:
        raise ValueError("unexpected outbound frame length")
    mask = os.urandom(4)
    data = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
    return bytes((128 | opcode, 128 | len(payload))) + mask + data


def read_exact(stream, n):
    value = stream.read(n)
    if len(value) != n:
        raise Failure("ws_eof")
    return value


def read_frame(stream):
    head, size = read_exact(stream, 2)
    fin, op = bool(head & 128), head & 15
    if head & 112 or size & 128 or (op >= 8 and (size > 125 or not fin)):
        raise Failure("ws_frame")
    if size == 126:
        size = struct.unpack("!H", read_exact(stream, 2))[0]
    elif size == 127:
        size = struct.unpack("!Q", read_exact(stream, 8))[0]
    if size > 65536:
        raise Failure("ws_oversize")
    return fin, op, read_exact(stream, size)


def ws_request(name, serial, kind):
    if kind.endswith("_ping"):
        return frame(9, serial)
    rid = int.from_bytes(serial, "big")
    if kind == "ws_api":
        data = {
            "bn-spot": {"method": "time", "id": rid},
            "bn-perp": {"method": "ticker.price", "id": rid, "params": {"symbol": "BTCUSDT"}},
            "lighter": {"type": "ping"},
            "hyperliquid": {"method": "post", "id": rid, "request": {
                "type": "info", "payload": {"type": "l2Book", "coin": "BTC"}}},
        }[name]
    elif name == "lighter":
        data = {"type": "ping"}
    elif name.startswith("bn-"):
        data = {"method": "LIST_SUBSCRIPTIONS", "id": rid}
    elif name.startswith("gate-"):
        channel = "spot.ping" if name == "gate-spot" else "futures.ping"
        data = {"time": int(time.time()), "channel": channel}
    else:
        data = {"method": "ping"} if name == "hyperliquid" else {"op": "ping"}
    return frame(1, json.dumps(data, separators=(",", ":")).encode())


def matches(name, serial, msg, kind="ws"):
    if msg.get("error") or msg.get("type") == "error" or msg.get("channel") == "error" or "code" in msg:
        raise Failure("ws_rejected")
    rid = int.from_bytes(serial, "big")
    if name.startswith("bn-"):
        if msg.get("id") != rid:
            return False
        result = msg.get("result")
        if kind == "ws":
            return isinstance(result, list)
        if msg.get("status") != 200 or not isinstance(result, dict):
            raise Failure("ws_api_response")
        if name == "bn-spot":
            return isinstance(result.get("serverTime"), int)
        return result.get("symbol") == "BTCUSDT" and bool(result.get("price"))
    if name == "hyperliquid" and kind == "ws_api":
        data = msg.get("data")
        if msg.get("channel") != "post" or not isinstance(data, dict) or data.get("id") != rid:
            return False
        response = data.get("response")
        if not isinstance(response, dict) or response.get("type") != "info":
            raise Failure("ws_api_response")
        payload = response.get("payload")
        return (isinstance(payload, dict) and payload.get("type") == "l2Book"
                and valid_rest(name, payload.get("data")))
    if name in ("ondoperps", "lighter"):
        return msg.get("type") == "pong"
    expected = {"gate-spot": "spot.pong", "gate-perp": "futures.pong", "hyperliquid": "pong"}
    return name in expected and msg.get("channel") == expected[name]


class WebSocket:
    def __init__(self, name, ctx):
        self.name, self.ctx = name, ctx
        self.sock = self.response = None
        self.edge = {}
        self.connection = None

    def close(self):
        if self.response:
            self.response.close()
            self.response = None
        if self.sock:
            self.sock.close()
            self.sock = None

    def open(self, row):
        host, path = endpoint(self.name, row["kind"])
        row["fresh"] = 1
        self.sock = connect(host, self.ctx, row)
        self.connection = os.urandom(8)
        row["phase"] = "upgrade"
        key = base64.b64encode(os.urandom(16)).decode()
        headers = (f"GET {path} HTTP/1.1\r\nHost: {host}\r\n"
                   "Upgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Version: 13\r\n"
                   f"Sec-WebSocket-Key: {key}\r\nUser-Agent: exchange-latency/1\r\n\r\n")
        started = CLOCK()
        self.sock.sendall(headers.encode("ascii"))
        self.response = r = http.client.HTTPResponse(self.sock)
        r.begin()
        row["headers_ms"] = ms(started)
        self.edge = edge_metadata(r)
        row.update(self.edge)
        check_status(r, 101)
        guid = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
        accept = base64.b64encode(hashlib.sha1((key + guid).encode()).digest()).decode()
        if (r.getheader("Upgrade", "").lower() != "websocket"
                or "upgrade" not in r.getheader("Connection", "").lower()
                or r.getheader("Sec-WebSocket-Accept") != accept):
            raise Failure("ws_upgrade")

    def measure(self, row):
        if self.sock is None:
            self.open(row)
        row.update(self.edge, phase="ws", peer=self.sock.getpeername()[0], connection=self.connection)
        kind = row["kind"]
        control = kind.endswith("_ping")
        serial = os.urandom(4)
        request = ws_request(self.name, serial, kind)
        self.sock.settimeout(TIMEOUT)
        started = CLOCK()
        self.sock.sendall(request)
        fragments = None
        while True:
            remaining = TIMEOUT - (CLOCK() - started)
            if remaining <= 0:
                raise socket.timeout()
            self.sock.settimeout(remaining)
            fin, op, payload = read_frame(self.response.fp)
            elapsed = ms(started)
            if op == 8:
                code = int.from_bytes(payload[:2], "big") if len(payload) >= 2 else 1005
                raise Failure(f"ws_close_{code}")
            if op == 9:
                self.sock.sendall(frame(10, payload))
                continue
            if op == 10:
                if control and payload == serial:
                    break
                continue
            if op == 1 and fragments is None:
                fragments = bytearray()
            elif op != 0 or fragments is None:
                raise Failure("ws_opcode")
            fragments.extend(payload)
            if len(fragments) > 65536:
                raise Failure("ws_oversize")
            if not fin:
                continue
            msg = json.loads(fragments)
            fragments = None
            if not isinstance(msg, dict):
                raise Failure("ws_response")
            if self.name == "lighter" and msg.get("type") == "ping":
                self.sock.sendall(frame(1, b'{"type":"pong"}'))
            elif not control and matches(self.name, serial, msg, kind):
                break
        row["rtt_ms"] = elapsed
        if not control and self.name.startswith("gate-"):
            header = msg.get("header")
            header = header if isinstance(header, dict) else {}
            gateway_timing(row, header.get("x_in_time"), header.get("x_out_time"))


def classify(exc):
    if isinstance(exc, Failure):
        return str(exc)
    if isinstance(exc, socket.gaierror):
        return "dns_error"
    if isinstance(exc, (socket.timeout, TimeoutError)):
        return "timeout"
    if isinstance(exc, ssl.SSLCertVerificationError):
        return "certificate"
    if isinstance(exc, ssl.SSLError):
        return "tls_error"
    if isinstance(exc, ValueError):
        return "bad_response"
    return type(exc).__name__


def tcp_info(client, row):
    """Optional Linux tcp_info snapshot. Called after timing, before closing on error."""
    if not sys.platform.startswith("linux") or not hasattr(socket, "TCP_INFO") or client.sock is None:
        return
    try:
        raw = client.sock.getsockopt(socket.IPPROTO_TCP, socket.TCP_INFO, 104)
    except OSError:
        return
    if not isinstance(raw, bytes) or len(raw) < 104:
        return
    # linux/uapi/linux/tcp.h: tcpi_rtt, tcpi_rttvar (us), tcpi_total_retrans (segments).
    srtt, variation, total = struct.unpack_from("=II24xI", raw, 68)
    baseline = 0 if row["fresh"] else getattr(client, "last_retrans", 0)
    row.update(srtt_ms=srtt / 1000, rttvar_ms=variation / 1000, retrans=max(0, total - baseline))
    client.last_retrans = total


def sample_row(target, kind, slot):
    return dict(target=target, kind=kind, slot=slot, actual=time.time(), fresh=0, phase="start",
                peer=None, dns_ms=None, tcp_ms=None, tls_ms=None, headers_ms=None, rtt_ms=None,
                srtt_ms=None, rttvar_ms=None, retrans=None, error="", elapsed_ms=None,
                provider="", pop="", cache="", age_s=None, gate_in_us=None, gate_out_us=None,
                gateway_ms=None, outside_ms=None, timing="unsupported", connection=None)


def measure(client, target, kind, slot):
    row = sample_row(target, kind, slot)
    started = CLOCK()
    retry = 0
    try:
        client.measure(row)
        row["phase"] = "ok"
    except (OSError, Failure, ValueError, http.client.HTTPException) as exc:
        row["error"] = classify(exc)
        row["timing"] = "failed"
        retry = getattr(exc, "retry", 0)
    row["elapsed_ms"] = ms(started)
    tcp_info(client, row)
    if kind == "cold" or row["error"]:
        client.close()
    return row, retry


SCHEMA = """
CREATE TABLE run (
    node TEXT, targets TEXT, start INTEGER, end INTEGER, finished INTEGER, heartbeat REAL,
    state TEXT, launches INTEGER, version INTEGER
);
CREATE TABLE samples (
    target TEXT, kind TEXT, slot INTEGER, actual REAL, fresh INTEGER, phase TEXT,
    peer TEXT, dns_ms REAL, tcp_ms REAL, tls_ms REAL, headers_ms REAL,
    rtt_ms REAL, elapsed_ms REAL, error TEXT, srtt_ms REAL, rttvar_ms REAL, retrans INTEGER,
    provider TEXT, pop TEXT, cache TEXT, age_s INTEGER, gate_in_us INTEGER, gate_out_us INTEGER,
    gateway_ms REAL, outside_ms REAL, timing TEXT, connection BLOB,
    PRIMARY KEY(target,kind,slot)
) WITHOUT ROWID;
"""
INSERT = """INSERT INTO samples VALUES
 (:target,:kind,:slot,:actual,:fresh,:phase,:peer,:dns_ms,:tcp_ms,:tls_ms,
  :headers_ms,:rtt_ms,:elapsed_ms,:error,:srtt_ms,:rttvar_ms,:retrans,
  :provider,:pop,:cache,:age_s,:gate_in_us,:gate_out_us,:gateway_ms,:outside_ms,:timing,:connection)"""


@contextlib.contextmanager
def database(path, readonly=False):
    uri = path.resolve().as_uri() + ("?mode=ro" if readonly else "?mode=rw")
    with contextlib.closing(sqlite3.connect(uri, uri=True, timeout=15)) as db:
        db.row_factory = sqlite3.Row
        yield db


def init_db(path, node, targets, start, duration):
    path.touch(mode=0o600, exist_ok=False)
    with database(path) as db, db:
        db.executescript(SCHEMA)
        db.execute("INSERT INTO run VALUES(?,?,?,?,NULL,NULL,'ready',0,2)",
                   (node, ",".join(targets), start, start + duration))


def info(db):
    run = dict(db.execute("SELECT * FROM run").fetchone())
    if run["version"] != 2:
        raise ValueError("expected a v2 database; use the original script for v1 measurements")
    run["targets"] = run["targets"].split(",")
    return run


def ceil_slot(ts, interval):
    return math.ceil(ts / interval) * interval


def next_slot(ts, kind):
    # Put the minute probe between two regular REST calls.
    phase = 3 if kind == "cold" else 0
    return ceil_slot(ts - phase, PERIOD[kind]) + phase


def budget_key(name, kind):
    return name, "ws" if kind.startswith("ws") else "http", endpoint(name, kind)


def restrictions(db):
    marks = ",".join("?" for _ in DENIED)
    rows = db.execute(f"SELECT target,kind,slot,error FROM samples WHERE error IN ({marks}) ORDER BY slot", DENIED)
    return {budget_key(r["target"], r["kind"]): r for r in rows}


def cooldown(error, failures, retry):
    if error in DENIED:
        return math.inf
    base = 60 if error == "http_429" else 1
    return max(retry, min(300, base * (2 ** min(failures - 1, 9))))


def worker(name, kind, ctx, run, last, stop, output, busy, blocked):
    """Each stream has at most one request outstanding. Never catch up in bursts."""
    interval = PERIOD[kind]
    # Stagger connections to keep the probe itself out of the tail.
    offset = list(TARGETS).index(name) * 0.03 + {"ws": 0.02, "ws_api": 0.26, "rest": 0.52, "cold": 0.70}[kind]
    key = name, kind
    budget = budget_key(name, kind)
    client = (WebSocket if kind.startswith("ws") else Rest)(name, ctx)
    failures = 0
    ping_failures = 0
    try:
        while not stop.is_set():
            earliest = max(run["start"], last + interval, blocked.get(budget, 0))
            if earliest >= run["end"]:
                return
            slot = next_slot(max(earliest, time.time() - offset - 0.15), kind)
            if slot >= run["end"]:
                return
            due = slot + offset
            if stop.wait(max(0, due - time.time())):
                return
            if abs(time.time() - due) > 0.5 or blocked.get(budget, 0) > due:
                continue
            busy[key] = CLOCK()
            row, retry = measure(client, name, kind, slot)
            busy.pop(key, None)
            output.put(row)
            last = slot
            error = row["error"]
            if error:
                failures += 1
                delay = cooldown(error, failures, retry)
                until = time.time() + delay
                if error.startswith("http_"):
                    blocked[budget] = max(blocked.get(budget, 0), until)
                last = max(slot, until - interval)
                if failures == 1 or failures % 10 == 0:
                    print(f"{iso(time.time())} {name}/{kind} {row['phase']} {error} retry={delay}s", flush=True)
            else:
                failures = 0
                # One matched protocol echo on the same socket, never a second dial.
                # Suspend echoes if the server doesn't support them so the main probe can recover.
                ping = kind + "_ping"
                if (kind.startswith("ws") and not slot % PERIOD[ping] and not stop.is_set()
                        and ping_failures < 2 and time.time() < min(due + interval, run["end"])):
                    busy[key] = CLOCK()
                    echo, _ = measure(client, name, ping, slot)
                    busy.pop(key, None)
                    output.put(echo)
                    ping_failures = ping_failures + 1 if echo["error"] else 0
                    if ping_failures == 2:
                        print(f"{name}/{ping} suspended after 2 consecutive failures", flush=True)
    finally:
        client.close()


def drain(db, output, heartbeat=False):
    pending = []
    while True:
        try:
            pending.append(output.get_nowait())
        except queue.Empty:
            break
    with db:
        if pending:
            db.executemany(INSERT, pending)
        if heartbeat:
            db.execute("UPDATE run SET heartbeat=?", (time.time(),))


def collect(db):
    run = info(db)
    if run["state"] == "completed":
        return
    stop = threading.Event()
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, lambda *_: stop.set())
    ctx = ssl.create_default_context()
    ctx.set_alpn_protocols(["http/1.1"])
    output, busy = queue.Queue(), {}
    blocked = {key: math.inf for key in restrictions(db)}
    threads = []
    errors = queue.Queue()

    def guarded(*args):
        try:
            worker(*args)
        except Exception as exc:
            errors.put(exc)
            stop.set()

    with db:
        db.execute("UPDATE run SET state='running',finished=NULL,heartbeat=?,launches=launches+1", (time.time(),))
    print(f"{run['node']}  {iso(run['start'])} .. {iso(run['end'])} UTC", flush=True)
    for name in run["targets"]:
        for kind in kinds(name):
            if kind.endswith("_ping"):
                continue
            previous = db.execute("SELECT MAX(slot) FROM samples WHERE target=? AND kind=?",
                                  (name, kind)).fetchone()[0]
            args = name, kind, ctx, run, previous or 0, stop, output, busy, blocked
            thread = threading.Thread(target=guarded, args=args, name=f"{name}/{kind}", daemon=True)
            threads.append(thread)
            thread.start()
    heartbeat = CLOCK()
    while not stop.is_set() and time.time() < run["end"]:
        stop.wait(min(0.75, max(0, run["end"] - time.time())))
        tick = CLOCK() - heartbeat >= 5
        drain(db, output, tick)
        if tick:
            heartbeat = CLOCK()
            for key, began in busy.copy().items():
                if CLOCK() - began > 45:
                    raise RuntimeError(f"{key} stalled, exiting for supervisor restart")
    finished = min(run["end"], max(run["start"], int(time.time())))
    # Allow in-flight probes to finish, without admitting any new samples.
    stop.set()
    limit = CLOCK() + 12
    for thread in threads:
        thread.join(max(0, limit - CLOCK()))
    drain(db, output)
    if not errors.empty():
        raise errors.get()
    state = "completed" if finished == run["end"] else "stopped"
    with db:
        db.execute("UPDATE run SET state=?,finished=?,heartbeat=?", (state, finished, time.time()))
    print(f"{state} {iso(finished)}", flush=True)


def quantile(ordered, p):
    """Linear interpolation at (n - 1) * p, like PERCENTILE.INC."""
    if not ordered:
        return None
    i = (len(ordered) - 1) * p
    lo = int(i)
    return round(ordered[lo] + (ordered[math.ceil(i)] - ordered[lo]) * (i - lo), 4)


def distribution(values):
    values = sorted(values)
    return {name: quantile(values, p) for name, p in
            (("min", 0), ("p50", .5), ("p90", .90), ("p95", .95),
             ("p99", .99), ("p999", .999), ("max", 1))}


def route_stats(rows):
    """Phase distributions keep their own denominators. A missing gateway is never zero."""
    result = {}
    for field in ("dns", "tcp", "tls", "headers", "srtt", "rttvar", "gateway", "outside",
                  "edge_tcp", "edge_srtt"):
        key = field.split("_")[-1] + "_ms"
        selected = (r for r in rows if r["provider"]) if field.startswith("edge_") else rows
        values = sorted(r[key] for r in selected if r[key] is not None)
        result[field + "_n"] = len(values)
        for p in (50, 95, 99):
            result[f"{field}_p{p}"] = quantile(values, p / 100)
    result["retrans"] = sum(r["retrans"] or 0 for r in rows) if result["srtt_n"] else None
    for label, key in (("gateway_timing", "timing"), ("cdn", "provider"), ("pops", "pop"),
                       ("cache_status", "cache")):
        counts = collections.Counter(r[key] for r in rows if r[key])
        result[label] = " ".join(f"{k}={v}" for k, v in counts.most_common())
    return result


def routes(node, target, kind, rows, start, end):
    groups = collections.defaultdict(list)
    for r in rows:
        groups[r["peer"], r["provider"], r["pop"], r["cache"]].append(r)
    for (peer, provider, pop, cache), group in groups.items():
        good = [r for r in group if not r["error"]]
        yield dict(node=node, target=target, kind=kind, endpoint="".join(endpoint(target, kind)),
                   start_utc=iso(start), end_utc=iso(end), peer=peer, provider=provider, pop=pop,
                   cache=cache, attempted=len(group), ok=len(good), failed=len(group)-len(good),
                   **distribution(r["elapsed_ms" if kind == "cold" else "rtt_ms"] for r in good),
                   **route_stats(group))


def summarize(node, target, kind, rows, start, end):
    interval = PERIOD[kind]
    first = next_slot(start, kind)
    expected = max(0, (next_slot(end, kind) - first) // interval)
    good = [r for r in rows if not r["error"]]
    errors = collections.Counter(r["phase"] + "/" + r["error"] for r in rows if r["error"])
    column = "elapsed_ms" if kind == "cold" else "rtt_ms"
    vals = [r[column] for r in good]
    jitter = sorted(abs(b[column] - a[column]) for a, b in zip(good, good[1:])
                    if b["slot"] - a["slot"] == interval and (kind == "cold" or not b["fresh"])
                    and a["connection"] == b["connection"])
    valid_slots = [first - interval] + [r["slot"] for r in good] + [first + expected * interval]
    missed = max((b - a) // interval - 1 for a, b in zip(valid_slots, valid_slots[1:]))
    new = sum(r["fresh"] for r in rows)
    result = dict(
        node=node, target=target, kind=kind, endpoint="".join(endpoint(target, kind)),
        start_utc=iso(start), end_utc=iso(end),
        expected=expected, attempted=len(rows), ok=len(good), failed=len(rows) - len(good),
        missing=expected - len(rows), ok_pct=round(100 * len(good) / expected, 4) if expected else None,
        failure_pct=round(100 * (1 - len(good) / len(rows)), 4) if rows else None,
        timeouts=sum(r["error"] == "timeout" for r in rows),
        limited=sum(r["error"] == "http_429" for r in rows),
        max_missed_slots=missed, max_missed_s=missed * interval,
        fresh_attempts=new, ws_redials=max(0, new - int(bool(rows and rows[0]["fresh"])))
        if kind in ("ws", "ws_api") else None,
        avg=round(statistics.fmean(vals), 4) if vals else None,
        stddev=round(statistics.pstdev(vals), 4) if vals else None,
        **distribution(vals),
        jitter_n=len(jitter), jitter_avg=round(statistics.fmean(jitter), 4) if jitter else None,
        jitter_p50=quantile(jitter, .5), jitter_p95=quantile(jitter, .95), jitter_p99=quantile(jitter, .99),
        over_50ms=sum(x > 50 for x in vals), over_100ms=sum(x > 100 for x in vals),
        errors=" ".join(f"{k}={v}" for k, v in errors.most_common()),
        peers=" ".join(f"{k}={v}" for k, v in collections.Counter(
            r["peer"] for r in rows if r["peer"]).most_common()),
    )
    result.update(route_stats(rows))
    if kind == "rest":
        warm = sorted(r["rtt_ms"] for r in good if not r["fresh"])
    else:
        warm = []
    result.update(warm_n=len(warm), warm_p50=quantile(warm, .50), warm_p99=quantile(warm, .99))
    return result


def save_csv(path, records):
    temp = path.with_suffix(f".{os.getpid()}.tmp")
    with temp.open("w", encoding="utf-8-sig", newline="") as f:
        writer = csv.DictWriter(f, list(records[0]))
        writer.writeheader()
        writer.writerows(records)
    temp.replace(path)


def fmt(value):
    return "-" if value is None else f"{value:.2f}"


def display(rows):
    width = max(4, max(len(r["node"]) for r in rows))
    print(f"{'node':<{width}} {'target':<12} {'kind':<11} {'ok':>6} {'OK%':>7} {'fail':>5} {'miss':>6}"
          "     p50     p95     p99   p99.9     max    Jp95 edgeS50    GW50   out50  gap(s)  errors")
    for r in rows:
        fields = ("p50", "p95", "p99", "p999", "max", "jitter_p95", "edge_srtt_p50", "gateway_p50", "outside_p50")
        numbers = " ".join(f"{fmt(r[k]):>7}" for k in fields)
        print(f"{r['node']:<{width}} {r['target']:<12} {r['kind']:<11} {r['ok']:>6} {fmt(r['ok_pct']):>7}"
              f" {r['failed']:>5} {r['missing']:>6} {numbers} {r['max_missed_s']:>7}  {r['errors']}")


def report(paths, out=None, recent=False):
    runs = []
    for path in paths:
        with database(path, True) as db:
            run = info(db)
        run["path"] = path
        runs.append(run)
        stamp = run["heartbeat"]
        age = f"{max(0, int(time.time() - stamp))}s ago" if stamp else "-"
        print(f"{run['node']} {run['state']} launches={run['launches']} heartbeat={age}"
              f"  {iso(run['start'])} .. {iso(run['end'])}  {path}")
        if not run["finished"] and stamp and time.time() - stamp > 30:
            print("WARNING: stale heartbeat. Check container logs.")
    if len({r["node"] for r in runs}) != len(runs):
        raise ValueError("duplicate --node labels; choose one file per machine")
    if len({tuple(r["targets"]) for r in runs}) > 1:
        raise ValueError("target sets differ; use the same targets on each machine")
    start = max(r["start"] for r in runs)
    end = min(r["finished"] or min(r["end"], int(time.time()) - 2) for r in runs)
    if recent:
        start = max(start, end - 300)
    if start >= end:
        if len(runs) == 1:
            print("No elapsed sample window yet.")
            return
        raise ValueError("no common sampling window")
    print(f"Window {iso(start)} .. {iso(end)}  ({end - start}s); latency and jitter in ms")
    summary, hours, by_route = [], [], []
    for run in runs:
        with database(run["path"], True) as db:
            denied = restrictions(db)
            for name in run["targets"]:
                for kind in kinds(name):
                    rows = db.execute(
                        "SELECT * FROM samples WHERE target=? AND kind=? AND slot>=? AND slot<? ORDER BY slot",
                        (name, kind, start, end)).fetchall()
                    result = summarize(run["node"], name, kind, rows, start, end)
                    paused = denied.get(budget_key(name, kind))
                    if paused and paused["slot"] < end and paused["error"] not in result["errors"]:
                        result["errors"] += f" paused={paused['error']}@{iso(paused['slot'])}"
                    summary.append(result)
                    if out:
                        by_route.extend(routes(run["node"], name, kind, rows, start, end))
                        buckets = collections.defaultdict(list)
                        for row in rows:
                            buckets[row["slot"] // 3600].append(row)
                        for h in range(start // 3600, (end - 1) // 3600 + 1):
                            hours.append(summarize(run["node"], name, kind, buckets[h],
                                                   max(start, h * 3600), min(end, (h + 1) * 3600)))
                        del buckets
                    del rows
    summary.sort(key=lambda r: (list(PERIOD).index(r["kind"]), r["target"], r["node"]))
    display(summary)
    if out:
        out.mkdir(mode=0o700, parents=True, exist_ok=True)
        save_csv(out / "summary.csv", summary)
        save_csv(out / "hourly.csv", hours)
        if by_route:
            save_csv(out / "routes.csv", by_route)
        print(f"Reports saved in {out}")
    return summary


def run_file(path):
    with path.with_suffix(".lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with database(path) as db:
            collect(db)
        report([path], path.parent)


def latest():
    folder = (HOME / "latest").resolve()
    paths = list(folder.glob("*.sqlite3"))
    if len(paths) != 1:
        raise ValueError(f"no unique run found under {folder}")
    return paths[0]


def parse_start(value):
    when = dt.datetime.fromisoformat(value.replace("Z", "+00:00"))
    if when.tzinfo is None:
        raise ValueError("--start-at needs a time zone, e.g. +08:00 or Z")
    return math.ceil(when.timestamp())


def begin(args):
    if not re.fullmatch("[A-Za-z0-9][A-Za-z0-9._-]{0,47}", args.node):
        raise ValueError("--node: 1-48 ASCII letters, digits, dots, underscores or hyphens")
    if args.seconds is None and not (0 < args.hours <= 168):
        raise ValueError("--hours must be in (0, 168]")
    duration = args.seconds if args.seconds is not None else round(args.hours * 3600)
    if not (1 <= duration <= 604800):
        raise ValueError("duration must be between 1 second and 7 days")
    if not getattr(ssl, "HAS_TLSv1_3", False):
        print("WARNING: no TLS 1.3 support. Some venues may reject this client.", file=sys.stderr)
    targets = [n for n in TARGETS if n in args.targets]
    start = parse_start(args.start_at) if args.start_at else ceil_slot(time.time() + 1, 10)
    if start < time.time():
        raise ValueError("--start-at must be in the future")
    if args.command == "prepare":
        folder = args.root.resolve()
        folder.mkdir(mode=0o700, parents=True, exist_ok=True)
    else:
        folder = (args.root / (args.node + "-" + iso(start).replace(":", ""))).resolve()
        folder.mkdir(mode=0o700, parents=True)
    path = folder / (args.node + ".sqlite3")
    init_db(path, args.node, targets, start, duration)
    print(f"{args.node}: {iso(start)} .. {iso(start + duration)}  targets={','.join(targets)}", flush=True)
    if args.command == "run":
        run_file(path)


def ready(path):
    """A recently updated running database confirms the worker has started."""
    with database(path, True) as db:
        run = info(db)
    return (run["state"] == "running" and run["heartbeat"] is not None
            and 0 <= time.time() - run["heartbeat"] < 20)


def main():
    os.umask(0o077)
    cli = argparse.ArgumentParser(description=__doc__)
    commands = cli.add_subparsers(dest="command", required=True)
    for command, desc in (("prepare", "initialize an empty run for Docker"),
                          ("run", "run in the foreground")):
        sub = commands.add_parser(command, help=desc)
        sub.add_argument("--node", default=socket.gethostname().split(".")[0])
        sub.add_argument("--targets", nargs="+", choices=list(TARGETS), default=list(TARGETS))
        sub.add_argument("--start-at", metavar="ISO8601", required=command == "prepare",
                         help="absolute time with Z or a UTC offset")
        duration = sub.add_mutually_exclusive_group()
        duration.add_argument("--hours", type=float, default=16)
        duration.add_argument("--seconds", type=int)
        sub.add_argument("--root", type=Path, default=HOME, required=command == "prepare")
    for command, desc in (("worker", "run or resume an initialized database"),
                          ("ready", "check the worker heartbeat")):
        commands.add_parser(command, help=desc).add_argument("file", type=Path)
    sub = commands.add_parser("status", help="last five minutes")
    sub.add_argument("file", type=Path, nargs="?")
    sub = commands.add_parser("report", help="report on the common UTC time window")
    sub.add_argument("files", type=Path, nargs="*")
    sub.add_argument("--out", type=Path, help="save summary, hourly and route CSVs")
    args = cli.parse_args()
    if args.command in ("prepare", "run"):
        begin(args)
    elif args.command == "worker":
        run_file(args.file)
    elif args.command == "ready":
        sys.exit(0 if ready(args.file) else 1)
    elif args.command == "status":
        report([args.file or latest()], recent=True)
    else:
        report(args.files or [latest()], args.out)


if __name__ == "__main__":
    try:
        main()
    except (ValueError, OSError, sqlite3.Error) as exc:
        sys.exit(f"ERROR: {exc}")
