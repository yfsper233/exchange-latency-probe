"""Offline regression checks. No exchange or container access."""
import contextlib
import csv
import io
import json
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time
import unittest
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import exchange_latency as p


def sample(slot, latency, fresh=0):
    row = p.sample_row("gate-spot", "ws", slot)
    row.update(actual=slot + .1, fresh=fresh,
               peer="192.0.2.1", dns_ms=None, tcp_ms=None, tls_ms=None, headers_ms=None,
               rtt_ms=latency, elapsed_ms=latency or 5000, error="", phase="ok",
               srtt_ms=None, rttvar_ms=None, retrans=None)
    if latency is None:
        row.update(error="timeout", phase="ws")
    return row


class Metrics(unittest.TestCase):
    def test_per_request_subtraction_excludes_connect_and_cannot_subtract_quantiles(self):
        rows = []
        start = 1797501600000000
        for i, (request, server) in enumerate([(10, 9), (20, 1), (30, 25)]):
            r = dict(sample(3 + i * 60, request, 1), kind="cold", elapsed_ms=request+100)
            p.gateway_timing(r, str(start), str(start + server * 1000))
            rows.append(r)
        summary = p.summarize("a", "gate-spot", "cold", rows, 0, 180)
        self.assertEqual(summary["gateway_n"], 3)
        self.assertEqual(summary["gateway_p50"], 9)
        self.assertEqual(summary["outside_p50"], 5)
        self.assertEqual(summary["outside_p99"], 18.72)
        self.assertEqual(summary["p50"], 120)

    def test_missing_cached_invalid_and_unknown_gateway(self):
        ts = 1797501600000000
        for fields, a, b, expected in (
            ({}, None, None, "absent"),
            ({}, ts, None, "invalid"),
            ({}, 123, 124, "invalid"),
            ({}, ts, ts - 1, "inconsistent"),
            ({}, ts, ts + 2001, "inconsistent"),
            ({"cache": "HIT"}, ts, ts + 500, "cached"),
            ({"age_s": 1}, ts, ts + 1, "cached"),
            ({"target": "ondoperps"}, ts, ts + 1, "unsupported"),
        ):
            row = dict(sample(0, 2), **fields)
            p.gateway_timing(row, a, b)
            self.assertEqual(row["timing"], expected)
            self.assertIsNone(row["gateway_ms"])
            self.assertIsNone(row["outside_ms"])

    def test_group_by_peer_pop_and_cache(self):
        rows = []
        for headers in ({"CF-Ray": "unique-SIN", "CF-Cache-Status": "DYNAMIC"},
                        {"X-Amz-Cf-Pop": "NRT12-C1", "X-Cache": "Hit from cloudfront", "Age": "6"},
                        {"X-Amz-Cf-Pop": "NRT12-C1", "X-Cache": "Miss from cloudfront"},
                        {"Server": "openresty"}):
            response = mock.Mock()
            response.getheader.side_effect = headers.get
            metadata = p.edge_metadata(response)
            self.assertNotIn("unique", str(metadata))
            rows.append(dict(sample(2 * len(rows), 4), tcp_ms=1, srtt_ms=2, **metadata))
        rows.append(dict(rows[0], peer="192.0.2.2", slot=8))
        by_route = list(p.routes("node", "gate-spot", "ws", rows, 0, 10))
        self.assertEqual(len(by_route), 5)
        self.assertEqual(rows[1]["cache"], "HIT")
        self.assertEqual(rows[1]["age_s"], 6)
        self.assertEqual(rows[0]["pop"], "SIN")
        self.assertIsNone(by_route[3]["edge_tcp_p50"])
        self.assertEqual(by_route[3]["tcp_p50"], 1)
        self.assertEqual(p.route_stats(rows)["edge_srtt_n"], 4)

    def test_ping_jitter_does_not_span_reconnects(self):
        rows = [dict(sample(0, 2), connection=b"a"), dict(sample(10, 5), connection=b"b")]
        self.assertEqual(p.summarize("n", "gate-spot", "ws_ping", rows, 0, 20)["jitter_n"], 0)

    def test_gaps_timeouts_new_sessions(self):
        rows = [sample(0, 1, 1), sample(2, 3), sample(4, None), sample(6, 10, 1),
                sample(8, 9), sample(12, 25), sample(14, 80, 1)]
        r = p.summarize("node", "gate-spot", "ws", rows, 0, 20)
        self.assertEqual([r[k] for k in ("expected", "ok", "failed", "missing", "timeouts")],
                         [10, 6, 1, 3, 1])
        self.assertEqual(r["ok_pct"], 60)
        self.assertEqual(r["jitter_n"], 2)
        self.assertEqual(r["jitter_avg"], 1.5)
        self.assertEqual(r["jitter_p95"], 1.95)
        self.assertEqual(r["p50"], 9.5)
        self.assertEqual(r["p99"], 77.25)
        self.assertEqual(r["max_missed_s"], 4)
        self.assertEqual(r["ws_redials"], 2)

    def test_boundaries_no_success(self):
        for kind, period in p.PERIOD.items():
            for a in range(61):
                r = p.summarize("n", "bn-spot", kind, [], a, a + 3600)
                self.assertEqual(r["missing"], 3600 // period)
                self.assertEqual(r["max_missed_s"], 3600)
                self.assertIsNone(r["p99"])
                self.assertIsNone(r["jitter_p95"])
        self.assertEqual(p.summarize("n", "gate-spot", "cold", [], 0, 3)["expected"], 0)
        self.assertEqual(p.summarize("n", "gate-spot", "cold", [], 3, 4)["expected"], 1)

    def test_retry_after_and_prohibition(self):
        self.assertEqual(p.cooldown("http_429", 1, 75), 75)
        self.assertEqual(p.cooldown("timeout", 18, 0), 300)
        self.assertEqual(p.cooldown("http_451", 1, 0), float("inf"))
        client = mock.Mock()
        client.measure.side_effect = socket.timeout()
        row, _ = p.measure(client, "gate-spot", "ws", 0)
        self.assertEqual(row["error"], "timeout")
        self.assertIsNone(row["rtt_ms"])
        client.close.assert_called_once()

    def test_cold_vs_reused(self):
        rows = [dict(sample(3, 2), elapsed_ms=40, fresh=1, tcp_ms=7)]
        cold = p.summarize("n", "gate-spot", "cold", rows, 0, 60)
        self.assertEqual(cold["p99"], 40)
        self.assertEqual(cold["tcp_p99"], 7)
        rest = p.summarize("n", "gate-spot", "rest", [dict(rows[0], slot=0), sample(5, 3)], 0, 10)
        self.assertEqual(rest["p50"], 2.5)
        self.assertEqual(rest["warm_p50"], 3)


def unmask(data):
    return bytes(x ^ data[2 + i % 4] for i, x in enumerate(data[6:]))


def inbound(op, body):
    return bytes([op, len(body)]) + body


class Protocol(unittest.TestCase):
    def test_only_public_requests_at_trading_endpoints(self):
        serial = (123).to_bytes(4, "big")
        expected = {
            "bn-spot": {"method": "time", "id": 123},
            "bn-perp": {"method": "ticker.price", "params": {"symbol": "BTCUSDT"}, "id": 123},
            "hyperliquid": {"method": "post", "id": 123, "request": {
                "type": "info", "payload": {"type": "l2Book", "coin": "BTC"}}},
            "lighter": {"type": "ping"},
        }
        for name in p.WS_API:
            data = json.loads(unmask(p.ws_request(name, serial, "ws_api")))
            self.assertEqual(data, expected[name])
            self.assertEqual(p.endpoint(name, "ws_api"), p.endpoint(name, "ws_api_ping"))
        self.assertEqual(p.endpoint("bn-spot", "ws_api")[0], "ws-api.binance.com")
        self.assertEqual(p.endpoint("bn-perp", "ws_api")[0], "ws-fapi.binance.com")
        self.assertNotEqual(p.budget_key("lighter", "ws"), p.budget_key("lighter", "ws_api"))
        self.assertEqual(p.endpoint("lighter", "ws_api")[1], "/stream")
        self.assertEqual([n for n,t in p.TARGETS.items() if t.body], ["hyperliquid"])
        self.assertEqual(json.loads(p.TARGETS["hyperliquid"].body), {"type":"l2Book","coin":"BTC"})

    def test_match_api_result_and_id(self):
        serial = (123).to_bytes(4, "big")
        for name, result in [("bn-spot", {"serverTime": 123456789}),
                             ("bn-perp", {"symbol": "BTCUSDT", "price": "123"})]:
            msg = {"id": 123, "status": 200, "result": result}
            self.assertTrue(p.matches(name, serial, msg, "ws_api"))
            self.assertFalse(p.matches(name, serial, dict(msg, id=124), "ws_api"))
            self.assertFalse(p.matches(name, serial, msg, "ws"))
        post = {"channel":"post","data":{"id":123,"response":{"type":"info","payload":{
            "type":"l2Book","data":{"levels":[[],[]],"coin":"BTC"}}}}}
        self.assertTrue(p.matches("hyperliquid", serial, post, "ws_api"))
        post["data"]["id"] = 456
        self.assertFalse(p.matches("hyperliquid", serial, post, "ws_api"))
        self.assertTrue(p.matches("lighter", serial, {"type":"pong"}, "ws_api"))

    def test_linux_tcp_info_offsets_and_redial(self):
        client = p.WebSocket("gate-spot", None)
        client.sock = mock.Mock()
        buffer = bytearray(104)
        p.struct.pack_into("=II", buffer, 68, 1234, 567)
        p.struct.pack_into("=I", buffer, 100, 8)
        client.sock.getsockopt.return_value = bytes(buffer)
        row = sample(0, 1, 1)
        with mock.patch.object(sys, "platform", "linux"), mock.patch.object(socket, "TCP_INFO", 11, create=True):
            p.tcp_info(client, row)
            self.assertEqual((row["srtt_ms"], row["rttvar_ms"], row["retrans"]), (1.234, .567, 8))
            row["fresh"] = 0
            p.tcp_info(client, row)
            self.assertEqual(row["retrans"], 0)
            row["fresh"] = 1
            p.tcp_info(client, row)
            self.assertEqual(row["retrans"], 8)

    def test_binance_matching_and_interleaved_ping(self):
        client = p.WebSocket("bn-spot", None)
        client.sock = mock.Mock()
        client.sock.getpeername.return_value = ("192.0.2.1", 443)
        parts = [inbound(0x81, b'{"result":[],"id":456}'), inbound(1, b'{"result":'),
                 inbound(0x89, b'check'), inbound(0x80, b'[],"id":123}')]
        client.response = mock.Mock(fp=io.BytesIO(b"".join(parts)))
        with mock.patch.object(p.os, "urandom", return_value=(123).to_bytes(4, "big")):
            row, _ = p.measure(client, "bn-spot", "ws", 0)
        sent = client.sock.sendall.call_args_list
        self.assertEqual(json.loads(unmask(sent[0].args[0])), {"method": "LIST_SUBSCRIPTIONS", "id": 123})
        self.assertEqual(unmask(sent[1].args[0]), b"check")
        self.assertEqual(sent[1].args[0][0], 0x8A)
        self.assertEqual(row["error"], "")

    def test_lighter_needs_matching_pong(self):
        client = p.WebSocket("lighter", None)
        client.sock = mock.Mock()
        client.sock.getpeername.return_value = ("192.0.2.1", 443)
        body = inbound(0x81, b'{"type":"ping"}') + inbound(0x8A, b"old") + inbound(0x8A, b"abcd")
        client.response = mock.Mock(fp=io.BytesIO(body))
        with mock.patch.object(p.os, "urandom", return_value=b"abcd"):
            row, _ = p.measure(client, "lighter", "ws_ping", 0)
        sent = client.sock.sendall.call_args_list
        self.assertEqual(sent[0].args[0][0], 0x89)
        self.assertEqual(json.loads(unmask(sent[1].args[0])), {"type": "pong"})
        self.assertEqual(row["error"], "")

    def test_response_validation(self):
        expected = {"gate-spot": {"channel": "spot.pong"}, "gate-perp": {"channel": "futures.pong"},
                    "hyperliquid": {"channel": "pong"}, "ondoperps": {"type": "pong"}}
        for key, payload in expected.items():
            self.assertTrue(p.matches(key, b"", payload))
            self.assertFalse(p.matches(key, b"", {"type": "welcome"}))
        for key in p.TARGETS:
            self.assertFalse(p.valid_rest(key, {"error": "unavailable"}))
        with self.assertRaises(p.Failure):
            p.read_frame(io.BytesIO(b"\x81\x7f" + (65537).to_bytes(8, "big")))
        with self.assertRaises(p.Failure):
            p.read_frame(io.BytesIO(b"\x81\x08short"))


class RunTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name).resolve()

    def test_common_window_and_denial_before_overlap(self):
        paths = []
        for i in range(4):
            path = self.root / f"n{i}.sqlite3"
            paths.append(path)
            p.init_db(path, f"n{i}", ["gate-spot"], i * 10, 120)
            with p.database(path) as db, db:
                db.execute("UPDATE run SET finished=end,state='completed'")
                if i == 0:
                    db.execute(p.INSERT, dict(sample(0, None), phase="upgrade", error="http_451"))
                else:
                    db.executemany(p.INSERT, [sample(t, 5) for t in range(i * 10, 120 + i * 10, 2)])
        with contextlib.redirect_stdout(io.StringIO()):
            rows = p.report(paths, self.root)
            with self.assertRaises(ValueError):
                p.report(paths + [paths[-1]])
        self.assertEqual(len(rows), 16)
        with (self.root / "summary.csv").open(encoding="utf-8-sig") as f:
            exported = list(csv.DictReader(f))
        self.assertEqual(len(exported), 16)
        self.assertIn("paused=http_451", rows[0]["errors"])
        self.assertEqual(rows[0]["ok_pct"], 0)
        for row in rows[1:4]:
            self.assertEqual((row["ok"], row["expected"]), (45, 45))
        self.assertTrue((self.root / "hourly.csv").is_file())

    def test_prepare_common_utc_window_no_network(self):
        start = int(time.time()) + 600
        utc = p.iso(start)
        local = p.dt.datetime.fromtimestamp(start, p.dt.timezone(p.dt.timedelta(hours=8))).isoformat()
        for name, date in (("n1", utc), ("n2", local)):
            args = [sys.executable, "-I", "-B", p.__file__, "prepare", "--node", name,
                    "--root", str(self.root), "--start-at", date]
            subprocess.run(args, check=True, stdout=subprocess.DEVNULL)
            path = self.root / (name + ".sqlite3")
            self.assertFalse(p.ready(path))
            with p.database(path, True) as db:
                info = p.info(db)
                self.assertEqual(info["state"], "ready")
                self.assertEqual((info["start"], info["end"]), (start, start + 16 * 3600))
                self.assertEqual(info["targets"], list(p.TARGETS))
                self.assertEqual(db.execute("SELECT count(*) FROM samples").fetchone()[0], 0)
            self.assertNotEqual(subprocess.run(args, capture_output=True).returncode, 0)

    def test_prepare_rejects_invalid_start_or_label(self):
        for date, label in (("2020-01-01T00:00:00Z", "n1"), ("2099-01-01T00:00:00", "n2"),
                            ("2099-01-01T00:00:00Z", "../bad")):
            args = [sys.executable, "-I", "-B", p.__file__, "prepare", "--node", label,
                    "--root", str(self.root), "--start-at", date]
            self.assertNotEqual(subprocess.run(args, capture_output=True).returncode, 0)
        self.assertEqual(list(self.root.iterdir()), [])

    def test_heartbeat_checks_state_and_recency(self):
        path = self.root / "n.sqlite3"
        p.init_db(path, "n", ["gate-spot"], 100, 60)
        for state, age, expected in (("running", 0, True), ("running", 40, False), ("stopped", 0, False)):
            with p.database(path) as db, db:
                db.execute("UPDATE run SET state=?, heartbeat=?", (state, time.time() - age))
            self.assertEqual(p.ready(path), expected)

    def test_graceful_stop_then_resume(self):
        code = """
import exchange_latency as p,sys
def offline(self,row):
    row.update(rtt_ms=1.2,phase='ok')
p.Rest.measure=p.WebSocket.measure=offline
p.run_file(p.Path(sys.argv[1]))
"""
        path = self.root / "resume.sqlite3"
        start = int(time.time())
        p.init_db(path, "resume", ["gate-spot"], start, 5)
        cmd = [sys.executable, "-c", code, str(path)]
        cwd = Path(p.__file__).parent
        with subprocess.Popen(cmd, cwd=cwd, stdout=subprocess.DEVNULL) as child:
            until = time.monotonic() + 2
            while time.monotonic() < until:
                with p.database(path, True) as db:
                    if p.info(db)["launches"]:
                        break
                time.sleep(.05)
            child.terminate()
            self.assertEqual(child.wait(timeout=3), 0)
        with p.database(path, True) as db:
            self.assertEqual(p.info(db)["state"], "stopped")
        subprocess.run(cmd, cwd=cwd, timeout=8, stdout=subprocess.DEVNULL, check=True)
        with p.database(path, True) as db:
            run = p.info(db)
            self.assertEqual((run["state"], run["launches"], run["finished"]), ("completed", 2, start+5))

    def test_kill_and_resume_original_deadline(self):
        # Only the client I/O is stubbed. Kill the actual worker between SQLite commits.
        code = """
import exchange_latency as p,sys
def instant(self,row):
    row.update(rtt_ms=2.5,phase='ok',peer='192.0.2.1')
p.WebSocket.measure=p.Rest.measure=instant
p.run_file(p.Path(sys.argv[1]))
"""
        path = self.root / "kill.sqlite3"
        start = p.ceil_slot(time.time() + .5, 2)
        p.init_db(path, "kill", ["gate-spot"], start, 10)
        cmd = [sys.executable, "-c", code, str(path)]
        cwd = Path(p.__file__).parent
        child = subprocess.Popen(cmd, cwd=cwd, stdout=subprocess.DEVNULL)
        try:
            until = time.monotonic() + 5
            while time.monotonic() < until:
                with p.database(path, True) as db:
                    first = db.execute("SELECT min(slot) FROM samples WHERE kind='ws'").fetchone()[0]
                if first is not None:
                    break
                time.sleep(.1)
            self.assertEqual(first, start)
        finally:
            child.kill()
            child.wait(timeout=3)
        time.sleep(2.1)
        subprocess.run(cmd, cwd=cwd, timeout=15, stdout=subprocess.DEVNULL, check=True)
        with p.database(path) as db:
            meta = p.info(db)
            self.assertEqual(meta["launches"], 2)
            self.assertEqual(meta["finished"], start + 10)
            self.assertEqual(meta["state"], "completed")
            self.assertEqual(db.execute("PRAGMA integrity_check").fetchone()[0], "ok")
            slots = [r[0] for r in db.execute("SELECT slot FROM samples WHERE kind='ws' ORDER BY slot")]
        self.assertEqual(slots[0], start)
        self.assertEqual(slots[-1], start + 8)
        self.assertLess(len(slots), 5)
        self.assertEqual(len(slots), len(set(slots)))
        self.assertTrue((self.root / "summary.csv").exists())


if __name__ == "__main__":
    unittest.main()
