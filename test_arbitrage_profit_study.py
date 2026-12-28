import io
import json
import tempfile
import unittest
import urllib.error
from decimal import Decimal as D
from pathlib import Path

import arbitrage_profit_study as m

T0 = 1_800_000_000.0


def side(price, amount="100000", n=50, step=10, up=True):
    return [[str(int(price) + (i * step if up else -i * step)), amount] for i in range(n)]


def book(bid, ask, amount="100000", mult=1):
    return {"bids": side(bid * mult, amount, up=False), "asks": side(ask * mult, amount)}


def row(seq, t, bp_bid, bp_ask, nb_bid, nb_ask, nb_mult=1, amount="100000", nb_ok=True, bp_ok=True,
        nb_age=1.0, skew=0.2):
    b = {"ok": bp_ok, "http": 200 if bp_ok else 500, "error": None if bp_ok else "HTTP 500", "recv_epoch": t}
    if bp_ok:
        b.update(book(bp_bid, bp_ask, amount))
    n = {"ok": nb_ok, "http": 200 if nb_ok else 403, "error": None if nb_ok else "HTTP 403", "recv_epoch": t + skew}
    if nb_ok:
        n.update(book(nb_bid, nb_ask, amount, nb_mult))
        n["last_update_ms"] = (t + skew - nb_age) * 1000 if nb_age is not None else None
    return {"seq": seq, "bitpin": b, "nobitex": n}


def run(rows, fee="zero:0:0", wds=("0",), delay=600.0, bitpin_div=D(1), nob_div=D(1)):
    pairs = m.prepare_pairs(rows, bitpin_div, nob_div)
    return pairs, m.run_all(pairs, m.parse_fee_scenarios([fee]), [D(x) for x in wds], delay)


def pick(runners, mode, budget, wd=None):
    for r in runners:
        if r.mode == mode and int(r.budget) == budget and (wd is None or r.wd == D(wd)):
            return r
    raise KeyError


def edge_rows(n, cross, step=15.0, start=0):
    """Bitpin ask 290000/bid 289900 ; Nobitex bid=290000+cross."""
    return [row(i + 1, T0 + (start + i) * step, 289900, 290000, 290000 + cross, 290100 + cross) for i in range(n)]


class Walk(unittest.TestCase):
    def test_buy_partial_level(self):
        asks = [(D(100), D(1)), (D(200), D(10))]
        qty, avg = m.walk_buy(asks, D(200))
        self.assertEqual(qty, D(1) + D(100) / D(200))
        self.assertEqual(avg, D(200) / qty)

    def test_buy_insufficient_depth(self):
        self.assertIsNone(m.walk_buy([(D(100), D(1))], D(101)))

    def test_buy_exact_depth(self):
        self.assertEqual(m.walk_buy([(D(100), D(1))], D(100))[0], D(1))

    def test_sell_walk(self):
        got, avg = m.walk_sell([(D(100), D(1)), (D(90), D(5))], D(2))
        self.assertEqual(got, D(190))
        self.assertEqual(avg, D(95))

    def test_sell_insufficient(self):
        self.assertIsNone(m.walk_sell([(D(100), D(1))], D(2)))

    def test_evaluate_fees_exact(self):
        asks = [(D(100), D(1000))]
        bids = [(D(102), D(1000))]
        r = m.evaluate(asks, bids, 1000, D("0.01"), D("0.01"))
        notional = D(1000) / D("1.01")
        qty = notional / 100
        expected = qty * 102 * D("0.99") - 1000
        self.assertEqual(r["profit"], expected)
        self.assertLess(r["profit"], 0)  # 2% gross minus ~2% fees is negative

    def test_evaluate_withdrawal_and_depth(self):
        asks = [(D(100), D(1000))]
        bids = [(D(110), D(50))]
        self.assertEqual(m.evaluate(asks, bids, 1000, D(0), D(0))["status"], "OK")
        self.assertEqual(m.evaluate(asks, bids, 10000, D(0), D(0))["status"], "INSUFFICIENT_DEPTH_SELL")
        self.assertEqual(m.evaluate(asks, bids, 1000, D(0), D(0), D(20))["status"], "WITHDRAWAL_FEE_EXCEEDS_QUANTITY")
        self.assertEqual(m.evaluate([(D(100), D(1))], bids, 1000, D(0), D(0))["status"], "INSUFFICIENT_DEPTH_BUY")

    def test_slippage_reported(self):
        asks = [(D(100), D(1)), (D(110), D(100))]
        bids = [(D(120), D(1000))]
        r = m.evaluate(asks, bids, 1000, D(0), D(0))
        self.assertGreater(r["slip_buy"], 0)
        self.assertEqual(r["slip_sell"], 0)


class Units(unittest.TestCase):
    def test_detect_ten(self):
        rows = [row(i, T0 + i, 289900, 290000, 289900, 290000, nb_mult=10) for i in range(3)]
        div, ratio = m.detect_nobitex_divisor(rows, D(1))
        self.assertEqual(div, 10)

    def test_detect_one(self):
        rows = edge_rows(3, 0)
        self.assertEqual(m.detect_nobitex_divisor(rows, D(1))[0], 1)

    def test_detect_none(self):
        rows = [row(i, T0 + i, 289900, 290000, 289900, 290000, nb_mult=3) for i in range(3)]
        self.assertIsNone(m.detect_nobitex_divisor(rows, D(1))[0])

    def test_rial_bitpin_option(self):
        rows = [row(i, T0 + i, 2899000, 2900000, 2899000, 2900000) for i in range(3)]
        self.assertEqual(m.detect_nobitex_divisor(rows, D(10))[0], 10)  # Nobitex raw rial, Bitpin rial/10 -> divide Nobitex by 10

    def test_per_sample_unit_mismatch(self):
        rows = edge_rows(2, 0) + [row(9, T0 + 100, 289900, 290000, 289900 * 3, 290000 * 3)]
        pairs = m.prepare_pairs(rows, D(1), D(1))
        self.assertEqual(pairs[-1]["status"], "UNIT_MISMATCH")


class Validity(unittest.TestCase):
    def status(self, **kw):
        return m.prepare_pairs([row(1, T0, 289900, 290000, 290100, 290200, **kw)], D(1), D(1))[0]["status"]

    def test_ok(self):
        self.assertEqual(self.status(), "OK")

    def test_skew(self):
        self.assertEqual(self.status(skew=6.0), "PAIR_SKEW")

    def test_stale(self):
        self.assertEqual(self.status(nb_age=40.0), "NOBITEX_STALE")

    def test_no_timestamp(self):
        self.assertEqual(self.status(nb_age=None), "NOBITEX_NO_TIMESTAMP")

    def test_fetch_error_nobitex(self):
        self.assertEqual(self.status(nb_ok=False), "FETCH_ERROR_NOBITEX")

    def test_fetch_error_bitpin(self):
        self.assertEqual(self.status(bp_ok=False), "FETCH_ERROR_BITPIN")

    def test_crossed(self):
        r = row(1, T0, 290100, 290000, 290100, 290200)
        self.assertEqual(m.prepare_pairs([r], D(1), D(1))[0]["status"], "CROSSED_BOOK")


class Scenarios(unittest.TestCase):
    def test_persistent_edge_trades_once_with_exact_profit(self):
        rows = edge_rows(6, 1000)  # nobitex bid 291000 vs bitpin ask 290000
        _, rs = run(rows)
        r = pick(rs, "prefunded_ideal", 1_000_000)
        self.assertEqual(len(r.trades), 1)
        t = r.trades[0]
        # entry is the 3rd sample (after 2 confirming ones); 1M spent at ask 290000 (+10 steps for depth)
        qty = D(1_000_000) / D(290000)
        self.assertAlmostEqual(float(t["profit_toman"]), float(qty * 291000 - 1_000_000), places=3)
        self.assertEqual(r.episodes[0]["outcome"], "TRADED")
        self.assertEqual(r.episodes[0]["n_positive"], 6)

    def test_single_sample_spike_is_not_tradable(self):
        rows = edge_rows(2, -100) + edge_rows(1, 1000, start=2) + edge_rows(4, -100, start=3)
        for i, r in enumerate(rows):
            r["seq"] = i + 1
        _, rs = run(rows)
        r = pick(rs, "prefunded_ideal", 500_000)
        self.assertEqual(r.trades, [])
        self.assertEqual(r.episodes[0]["outcome"], "SINGLE_SAMPLE_NOT_PERSISTENT")
        self.assertIn("SINGLE_SAMPLE_NOT_PERSISTENT", r.rej["buy_bitpin_sell_nobitex"])

    def test_no_edge_no_trades_reason_net_not_positive(self):
        _, rs = run(edge_rows(8, -100))
        for r in rs:
            self.assertEqual(r.trades, [])
        self.assertIn("NET_NOT_POSITIVE_AFTER_COSTS", pick(rs, "prefunded_ideal", 500_000).rej["buy_bitpin_sell_nobitex"])

    def test_fees_kill_small_edge(self):
        rows = edge_rows(8, 600)  # ~0.2% gross
        _, free = run(rows)
        _, paid = run(rows, fee="f:0.0035:0.0035")
        self.assertEqual(len(pick(free, "prefunded_ideal", 500_000).trades), 1)
        self.assertEqual(pick(paid, "prefunded_ideal", 500_000).trades, [])

    def test_other_direction(self):
        rows = [row(i + 1, T0 + 15 * i, 291900, 292000, 289900, 290000) for i in range(6)]
        _, rs = run(rows)
        r = pick(rs, "prefunded_ideal", 500_000)
        self.assertEqual(r.trades[0]["direction"], "buy_nobitex_sell_bitpin")

    def test_insufficient_depth_reason(self):
        rows = [row(i + 1, T0 + 15 * i, 289900, 290000, 291000, 291100, amount="0.1") for i in range(6)]
        _, rs = run(rows)
        r = pick(rs, "prefunded_ideal", 4_000_000)
        self.assertEqual(r.trades, [])
        self.assertIn("INSUFFICIENT_DEPTH_BUY", r.rej["buy_bitpin_sell_nobitex"])

    def test_split_balance_blocks_big_budget_and_updates_ledger(self):
        rows = edge_rows(20, 3000)
        _, rs = run(rows)
        big = pick(rs, "prefunded_split", 2_000_000)
        self.assertEqual(big.trades, [])
        self.assertIn("INSUFFICIENT_BALANCE_SPLIT", big.rej["buy_bitpin_sell_nobitex"])
        small = pick(rs, "prefunded_split", 500_000)
        self.assertGreaterEqual(len(small.trades), 1)
        self.assertLess(small.bal["bp_irt"], D(1_000_000))
        self.assertGreater(small.bal["nb_irt"], D(1_000_000))

    def test_split_inventory_depletes(self):
        # constant edge for a long time with large re-arm gaps: inventory on Nobitex USDT must run out
        rows = edge_rows(400, 3000, step=400.0)
        _, rs = run(rows)
        r = pick(rs, "prefunded_split", 1_000_000)
        self.assertLessEqual(len(r.trades), 2)
        self.assertIn("INSUFFICIENT_BALANCE_SPLIT", r.rej["buy_bitpin_sell_nobitex"])

    def test_all_in_only_one_direction(self):
        rows = [row(i + 1, T0 + 15 * i, 291900, 292000, 289900, 290000) for i in range(10)]
        _, rs = run(rows)
        r = pick(rs, "all_in_bitpin", 500_000, "0")
        self.assertEqual(r.directions, ["buy_bitpin_sell_nobitex"])
        self.assertEqual(r.trades, [])

    def test_all_in_uses_later_book_after_delay(self):
        # edge exists for 4 samples then collapses; transfer delay 60 s -> sells into collapsed book
        good = edge_rows(4, 3000)
        bad = edge_rows(12, -100, start=4)
        rows = good + bad
        for i, r in enumerate(rows):
            r["seq"] = i + 1
        _, rs = run(rows, delay=60.0)
        r = pick(rs, "all_in_bitpin", 500_000, "0")
        self.assertEqual(len(r.trades), 1)
        self.assertLess(r.trades[0]["profit_toman"], 0)
        self.assertGreater(r.trades[0]["exec_t"] - r.trades[0]["entry_t"], 59)

    def test_all_in_no_sample_after_delay(self):
        _, rs = run(edge_rows(5, 3000), delay=3600.0)
        r = pick(rs, "all_in_bitpin", 500_000, "0")
        self.assertEqual(r.trades, [])
        self.assertIn("NO_VALID_SAMPLE_AFTER_TRANSFER_DELAY", r.rej["buy_bitpin_sell_nobitex"])

    def test_withdrawal_fee_reduces_all_in_profit(self):
        rows = edge_rows(40, 3000)
        _, rs = run(rows, wds=("0", "0.01"), delay=30.0)
        p0 = pick(rs, "all_in_bitpin", 500_000, "0").trades[0]["profit_toman"]
        p3 = pick(rs, "all_in_bitpin", 500_000, "0.01").trades[0]["profit_toman"]
        self.assertLess(p3, p0)

    def test_all_in_capital_cannot_be_reused_without_rebalance(self):
        # Two separate positive episodes: only the first may consume the Bitpin capital.
        rows = edge_rows(5, 3000) + edge_rows(3, -100, start=5) + edge_rows(8, 3000, start=8)
        for i, r in enumerate(rows):
            r["seq"] = i + 1
        _, rs = run(rows, delay=0.0)
        runner = pick(rs, "all_in_bitpin", 500_000, "0")
        self.assertEqual(len(runner.trades), 1)
        self.assertIn("CAPITAL_NOT_REBALANCED", runner.rej["buy_bitpin_sell_nobitex"])

    def test_stale_samples_break_episode(self):
        rows = edge_rows(6, 3000)
        rows[2]["nobitex"]["last_update_ms"] = (T0 - 500) * 1000
        rows[3]["nobitex"]["last_update_ms"] = (T0 - 500) * 1000
        _, rs = run(rows)
        r = pick(rs, "prefunded_ideal", 500_000)
        self.assertIn("NOBITEX_STALE", r.rej["buy_bitpin_sell_nobitex"])
        self.assertEqual(r.trades, [])

    def test_rearm_cooldown(self):
        rows = edge_rows(5, 3000) + edge_rows(3, -100, start=5) + edge_rows(5, 3000, start=8)
        for i, r in enumerate(rows):
            r["seq"] = i + 1
        _, rs = run(rows)
        r = pick(rs, "prefunded_ideal", 500_000)
        self.assertEqual(len(r.trades), 1)
        self.assertIn("REARM_COOLDOWN", r.rej["buy_bitpin_sell_nobitex"])

    def test_verdict_needs_data(self):
        _, rs = run(edge_rows(20, 3000))
        s = m.summarize_runner(pick(rs, "prefunded_ideal", 500_000), 0.1, 0.1)
        self.assertEqual(s["verdict"], "NOT_ENOUGH_DATA_YET")
        self.assertIsNone(s["extrapolated_30d_toman"])

    def test_verdict_never_says_proven(self):
        _, rs = run(edge_rows(20, 3000))
        s = m.summarize_runner(pick(rs, "prefunded_ideal", 500_000), 72, 3)
        self.assertNotIn("PROVEN", s["verdict"].replace("NOT_PROVEN", ""))


class Coverage(unittest.TestCase):
    def test_long_gaps_are_not_counted_as_coverage(self):
        pairs = [
            {"t": T0, "status": "OK"},
            {"t": T0 + 15, "status": "OK"},
            {"t": T0 + 30, "status": "OK"},
            {"t": T0 + 3600, "status": "OK"},
            {"t": T0 + 3615, "status": "OK"},
        ]
        c = m.calculate_coverage(pairs, 15)
        self.assertAlmostEqual(c["wall_clock_span_hours"], 3615 / 3600)
        self.assertAlmostEqual(c["valid_data_coverage_hours"], 45 / 3600)
        self.assertEqual(c["gap_count"], 1)
        self.assertEqual(c["gap_seconds"], 3570)
        self.assertAlmostEqual(c["coverage_pct"], 45 / 3615 * 100)

    def test_invalid_data_intervals_are_not_counted_as_coverage(self):
        pairs = [
            {"t": T0, "status": "OK"},
            {"t": T0 + 15, "status": "FETCH_ERROR_NOBITEX"},
            {"t": T0 + 30, "status": "OK"},
        ]
        c = m.calculate_coverage(pairs, 15)
        self.assertEqual(c["valid_data_coverage_hours"], 0)
        self.assertEqual(c["invalid_intervals"], 2)
        self.assertEqual(c["gap_count"], 0)
        self.assertEqual(c["longest_uncovered_interval_seconds"], 30)


class Collect(unittest.TestCase):
    def fake_fetch_factory(self, status=200):
        calls = []

        def fetch(name, url):
            calls.append((name, url))
            now = T0 + len(calls)
            rec = {"ok": status == 200, "http": status, "error": None if status == 200 else "HTTP %d" % status,
                   "recv_epoch": now, "retry_after": None}
            if status == 200:
                rec.update(book(289900, 290000))
                if name == "nobitex":
                    rec["last_update_ms"] = now * 1000
            return rec
        return fetch, calls

    def test_collect_writes_jsonl_and_min_interval(self):
        fetch, calls = self.fake_fetch_factory()
        clock_state = {"t": 0.0}
        sleeps = []

        def clock():
            return clock_state["t"]

        def sleeper(s):
            sleeps.append(s)
            clock_state["t"] += s
        with tempfile.TemporaryDirectory() as d:
            args = type("A", (), {"out": str(Path(d) / "x.jsonl"), "duration_seconds": 60.0, "interval": 1.0})()
            n = m.collect(args, fetcher=fetch, sleeper=sleeper, clock=clock)
            lines = Path(args.out).read_text().splitlines()
            self.assertEqual(len(lines), n)
            self.assertGreaterEqual(min(sleeps), m.MIN_INTERVAL_SECONDS - 1e-6)
            self.assertTrue(Path(args.out + ".meta.json").exists())
            meta = json.loads(Path(args.out + ".meta.json").read_text())
            self.assertFalse(meta["credentials_used"])
        self.assertEqual({c[0] for c in calls}, {"bitpin", "nobitex"})

    def test_429_backs_off(self):
        fetch, _ = self.fake_fetch_factory(status=429)
        st = {"t": 0.0}
        sleeps = []

        def sleeper(s):
            sleeps.append(s)
            st["t"] += s
        with tempfile.TemporaryDirectory() as d:
            args = type("A", (), {"out": str(Path(d) / "x.jsonl"), "duration_seconds": 400.0, "interval": 15.0})()
            m.collect(args, fetcher=fetch, sleeper=sleeper, clock=lambda: st["t"])
        self.assertGreaterEqual(sleeps[0], 60.0)
        self.assertGreater(max(sleeps), sleeps[0] - 1)

    def test_fetch_sends_no_credentials_and_only_get(self):
        seen = {}

        class Resp(io.BytesIO):
            status = 200

            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

        def opener(req, timeout=0):
            seen["method"], seen["headers"] = req.get_method(), dict(req.header_items())
            return Resp(json.dumps({"status": "ok", "lastUpdate": 1, "bids": [["1", "2"]], "asks": [["3", "4"]]}).encode())
        rec = m.fetch_one("nobitex", "https://example.invalid/x", opener=opener)
        self.assertTrue(rec["ok"])
        self.assertEqual(seen["method"], "GET")
        self.assertNotIn("authorization", {k.lower() for k in seen["headers"]})
        self.assertEqual(rec["last_update_ms"], 1)

    def test_fetch_http_error_recorded(self):
        def opener(req, timeout=0):
            raise urllib.error.HTTPError(req.full_url, 403, "Forbidden", {}, None)
        rec = m.fetch_one("nobitex", "https://example.invalid/x", opener=opener)
        self.assertFalse(rec["ok"])
        self.assertEqual(rec["http"], 403)

    def test_parse_rejects_malformed(self):
        for body in ['{"bids":[["a","1"]],"asks":[["1","1"]]}', '{"bids":[],"asks":[["1","1"]]}', "[]",
                     '{"status":"failed","bids":[["1","1"]],"asks":[["2","1"]]}']:
            with self.assertRaises(ValueError):
                m.parse_exchange_body("nobitex", body)


class EndToEnd(unittest.TestCase):
    def make_args(self, d, inp):
        return type("A", (), {"input": inp, "out_dir": str(Path(d) / "out"), "fee_scenario": m.DEFAULT_FEE_SCENARIOS,
                              "withdrawal_fee_usdt": ["0", "1"], "transfer_delay_seconds": 60.0,
                              "bitpin_unit": "toman", "interval_hint": 15.0})()

    def test_analyze_writes_all_outputs(self):
        rows = edge_rows(30, 3000) + edge_rows(30, -3000, start=30)
        for i, r in enumerate(rows):
            r["seq"] = i + 1
        with tempfile.TemporaryDirectory() as d:
            inp = Path(d) / "s.jsonl"
            inp.write_text("\n".join(json.dumps(r) for r in rows))
            rep = m.analyze(self.make_args(d, str(inp)))
            for f in ("samples.csv", "opportunities.csv", "trades.csv", "report.json", "report.md"):
                self.assertTrue((Path(d) / "out" / f).exists(), f)
            self.assertEqual(rep["pairs_valid"], 60)
            self.assertTrue(all(s["fee_status"] == "SCENARIO_UNVERIFIED" for s in rep["scenarios"]))
            md = (Path(d) / "out" / "report.md").read_text()
            self.assertIn("UNVERIFIED", md)
            self.assertIn("NOT proof", md)

    def test_nobitex_blocked_gives_clear_fetch_report(self):
        rows = [row(i + 1, T0 + 15 * i, 289900, 290000, 0, 0, nb_ok=False) for i in range(5)]
        with tempfile.TemporaryDirectory() as d:
            inp = Path(d) / "s.jsonl"
            inp.write_text("\n".join(json.dumps(r) for r in rows))
            rep = m.analyze(self.make_args(d, str(inp)))
            self.assertIn("fatal", rep)
            self.assertEqual(rep["fetch"]["nobitex_fail"], 5)
            self.assertIn("nobitex: HTTP 403", rep["fetch"]["errors"])
            self.assertNotIn("scenarios", rep)

    def test_unit_ten_end_to_end(self):
        rows = [row(i + 1, T0 + 15 * i, 289900, 290000, 291000, 291100, nb_mult=10) for i in range(6)]
        with tempfile.TemporaryDirectory() as d:
            inp = Path(d) / "s.jsonl"
            inp.write_text("\n".join(json.dumps(r) for r in rows))
            rep = m.analyze(self.make_args(d, str(inp)))
            self.assertEqual(rep["nobitex_divisor_detected"], "10")
            self.assertEqual(rep["pairs_valid"], 6)

    def test_analyze_verdict_coverage_excludes_long_gaps(self):
        times = [T0, T0 + 15, T0 + 30, T0 + 3600, T0 + 3615]
        rows = [row(i + 1, t, 289900, 290000, 289900, 290000) for i, t in enumerate(times)]
        with tempfile.TemporaryDirectory() as d:
            inp = Path(d) / "s.jsonl"
            inp.write_text("\n".join(json.dumps(r) for r in rows))
            rep = m.analyze(self.make_args(d, str(inp)))
            self.assertAlmostEqual(rep["hours_covered"], 45 / 3600)
            self.assertAlmostEqual(rep["coverage"]["wall_clock_span_hours"], 3615 / 3600)
            self.assertEqual(rep["coverage"]["gap_count"], 1)
            self.assertEqual(rep["coverage"]["gap_seconds"], 3570)


class Merge(unittest.TestCase):
    def test_two_chunks_are_merged_in_time_order(self):
        rows = edge_rows(12, 3000)
        with tempfile.TemporaryDirectory() as d:
            a, b = Path(d) / "a.jsonl", Path(d) / "b.jsonl"
            a.write_text("\n".join(json.dumps(r) for r in rows[:6]))
            b.write_text("\n".join(json.dumps(r) for r in rows[6:]))
            loaded = m.load_samples([str(b), str(a)])  # given out of order
            self.assertEqual([r["seq"] for r in loaded], list(range(1, 13)))
            pairs = m.prepare_pairs(loaded, D(1), D(1))
            self.assertEqual([p["t"] for p in pairs], sorted(p["t"] for p in pairs))
            args = EndToEnd().make_args(d, [str(a), str(b)])
            rep = m.analyze(args)
            self.assertEqual(rep["pairs_total"], 12)


class DiagnosticsFetch(unittest.TestCase):
    class Resp(io.BytesIO):
        status = 200
        headers = None

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

    def http_error(self, code, body, headers):
        import email.message
        msg = email.message.Message()
        for k, v in headers.items():
            msg[k] = v
        return urllib.error.HTTPError("https://example.invalid/x", code, "err", msg, io.BytesIO(body))

    def test_error_body_capped_at_500_bytes_and_headers_recorded(self):
        err = self.http_error(403, b"X" * 2000, {"Server": "cloudflare", "CF-RAY": "abc-FRA", "Date": "d", "Via": "1.1 v", "Retry-After": "30"})

        def opener(req, timeout=0):
            raise err
        rec = m.fetch_one("nobitex", "https://example.invalid/x", opener=opener)
        self.assertEqual(rec["http"], 403)
        self.assertFalse(rec["ok"])
        self.assertEqual(len(rec["error_body"].encode()), 500)
        self.assertEqual(rec["response_headers"], {"Server": "cloudflare", "Via": "1.1 v", "CF-RAY": "abc-FRA", "Date": "d", "Retry-After": "30"})
        self.assertEqual(rec["retry_after"], "30")
        self.assertIsNotNone(rec["duration"])

    def test_missing_headers_and_body_are_null_not_empty(self):
        err = self.http_error(502, b"", {"Server": "nginx"})

        def opener(req, timeout=0):
            raise err
        rec = m.fetch_one("nobitex", "https://example.invalid/x", opener=opener)
        self.assertEqual(rec["response_headers"]["Server"], "nginx")
        for k in ("Via", "CF-RAY", "Date", "Retry-After"):
            self.assertIsNone(rec["response_headers"][k], k)
        self.assertEqual(rec["error_body"], "")  # a real, empty body is not the same as unknown

    def test_unreadable_body_is_null(self):
        class Broken(urllib.error.HTTPError):
            def read(self, *a):
                raise OSError("connection reset")
        err = Broken("u", 403, "x", {}, None)

        def opener(req, timeout=0):
            raise err
        rec = m.fetch_one("nobitex", "https://example.invalid/x", opener=opener)
        self.assertIsNone(rec["error_body"])
        self.assertTrue(all(v is None for v in rec["response_headers"].values()))

    def test_body_cut_by_bytes_not_characters(self):
        text = "\u0627" * 400  # 2 bytes each
        self.assertLessEqual(len(m.body_snippet(text).encode("utf-8")), 500)
        self.assertIsNone(m.body_snippet(None))

    def test_network_failure_keeps_null_http_and_response_time_recorded(self):
        def opener(req, timeout=0):
            raise TimeoutError("timed out")
        rec = m.fetch_one("nobitex", "https://example.invalid/x", opener=opener)
        self.assertIsNone(rec["http"])
        self.assertIsNone(rec["recv_epoch"])
        self.assertFalse(rec["ok"])
        self.assertGreaterEqual(rec["duration"], 0)
        self.assertTrue(rec["error"].startswith("TimeoutError"))

    def test_parse_failure_stores_snippet(self):
        def opener(req, timeout=0):
            return self.Resp(b"<html>" + b"A" * 900)
        rec = m.fetch_one("nobitex", "https://example.invalid/x", opener=opener)
        self.assertFalse(rec["ok"])
        self.assertTrue(rec["error"].startswith("PARSE"))
        self.assertEqual(len(rec["error_body"]), 500)
        self.assertEqual(rec["http"], 200)

    def test_success_records_request_fields(self):
        def opener(req, timeout=0):
            r = self.Resp(json.dumps({"status": "ok", "lastUpdate": 5, "bids": [["1", "2"]], "asks": [["3", "4"]]}).encode())
            return r
        rec = m.fetch_one("nobitex", "https://example.invalid/x", opener=opener)
        self.assertTrue(rec["ok"])
        self.assertEqual(rec["http"], 200)
        self.assertIsNone(rec["error"])
        self.assertIsNone(rec["error_body"])
        self.assertGreaterEqual(rec["duration"], 0)


class RunnerNetwork(unittest.TestCase):
    class Resp(io.BytesIO):
        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

    def test_ok_lookup(self):
        seen = {}

        def opener(req, timeout=0):
            seen["method"] = req.get_method()
            seen["h"] = {k.lower() for k, _ in req.header_items()}
            return self.Resp(json.dumps({"ip": "203.0.113.7", "country": "US", "region": "Virginia", "city": "Ashburn", "org": "AS8075 Microsoft"}).encode())
        r = m.lookup_runner_network(opener=opener)
        self.assertEqual(r["status"], "OK")
        self.assertEqual((r["ip"], r["country"], r["region"]), ("203.0.113.7", "US", "Virginia"))
        self.assertEqual(seen["method"], "GET")
        self.assertNotIn("authorization", seen["h"])

    def test_failure_is_unavailable_with_nulls(self):
        def opener(req, timeout=0):
            raise OSError("no route")
        r = m.lookup_runner_network(opener=opener)
        self.assertEqual(r["status"], "UNAVAILABLE")
        for k in ("ip", "country", "region", "city", "org"):
            self.assertIsNone(r[k])

    def test_garbage_is_unavailable(self):
        for body in (b"not json", b"[]", b'{"country":"US"}', b'{"ip":""}', b'{"ip":5}'):
            r = m.lookup_runner_network(opener=lambda req, timeout=0, b=body: self.Resp(b))
            self.assertEqual(r["status"], "UNAVAILABLE", body)
            self.assertIsNone(r["ip"])

    def test_missing_region_stays_null(self):
        r = m.lookup_runner_network(opener=lambda req, timeout=0: self.Resp(b'{"ip":"198.51.100.1"}'))
        self.assertEqual(r["status"], "OK")
        self.assertIsNone(r["region"])
        self.assertIsNone(r["country"])

    def test_want_runner_network(self):
        import os
        old = os.environ.get("GITHUB_ACTIONS")
        try:
            os.environ.pop("GITHUB_ACTIONS", None)
            self.assertFalse(m.want_runner_network("auto"))
            os.environ["GITHUB_ACTIONS"] = "true"
            self.assertTrue(m.want_runner_network("auto"))
            self.assertFalse(m.want_runner_network("no"))
            os.environ.pop("GITHUB_ACTIONS", None)
            self.assertTrue(m.want_runner_network("yes"))
        finally:
            if old is None:
                os.environ.pop("GITHUB_ACTIONS", None)
            else:
                os.environ["GITHUB_ACTIONS"] = old

    def run_collect(self, mode):
        calls = []

        def ip_lookup():
            calls.append(1)
            return {"status": "OK", "ip": "203.0.113.%d" % len(calls)}

        def fetch(name, url):
            rec = {"ok": True, "http": 200, "error": None, "recv_epoch": T0, "retry_after": None}
            rec.update(book(289900, 290000))
            if name == "nobitex":
                rec["last_update_ms"] = T0 * 1000
            return rec
        st = {"t": 0.0}

        def sleeper(s):
            st["t"] += s
        with tempfile.TemporaryDirectory() as d:
            out = str(Path(d) / "x.jsonl")
            args = type("A", (), {"out": out, "duration_seconds": 20.0, "interval": 5.0, "record_runner_network": mode})()
            m.collect(args, fetcher=fetch, sleeper=sleeper, clock=lambda: st["t"], ip_lookup=ip_lookup)
            return json.loads(Path(out + ".meta.json").read_text()), len(calls)

    def test_collect_records_start_and_end_network(self):
        meta, n = self.run_collect("yes")
        self.assertEqual(n, 2)
        self.assertEqual(meta["runner_network_start"]["ip"], "203.0.113.1")
        self.assertEqual(meta["runner_network_end"]["ip"], "203.0.113.2")
        self.assertTrue(meta["runner_network_recorded"])

    def test_collect_no_lookup_when_off(self):
        meta, n = self.run_collect("no")
        self.assertEqual(n, 0)
        self.assertIsNone(meta["runner_network_start"])
        self.assertIsNone(meta["runner_network_end"])
        self.assertFalse(meta["runner_network_recorded"])

    def test_analyze_reads_network_from_meta(self):
        rows = edge_rows(6, 3000)
        with tempfile.TemporaryDirectory() as d:
            inp = Path(d) / "s.jsonl"
            inp.write_text("\n".join(json.dumps(r) for r in rows))
            Path(str(inp) + ".meta.json").write_text(json.dumps({"runner_network_recorded": True,
                "runner_network_start": {"status": "OK", "ip": "203.0.113.9"}, "runner_network_end": None}))
            rep = m.analyze(EndToEnd().make_args(d, [str(inp)]))
            self.assertEqual(rep["runner_network"]["s.jsonl.meta.json"]["start"]["ip"], "203.0.113.9")
            self.assertIsNone(rep["runner_network"]["s.jsonl.meta.json"]["end"])

    def test_analyze_without_meta_is_null_not_guess(self):
        rows = edge_rows(6, 3000)
        with tempfile.TemporaryDirectory() as d:
            inp = Path(d) / "s.jsonl"
            inp.write_text("\n".join(json.dumps(r) for r in rows))
            rep = m.analyze(EndToEnd().make_args(d, [str(inp)]))
            info = rep["runner_network"]["s.jsonl.meta.json"]
            self.assertIsNone(info["start"])
            self.assertIn("UNAVAILABLE", info["status"])


def err_rec(code, t, dur=0.2, body="blocked"):
    return {"ok": False, "http": code, "error": ("HTTP %s" % code) if code else "TimeoutError: x", "recv_epoch": t if code else None,
            "request_epoch": t, "duration": dur, "error_body": body if code else None,
            "response_headers": {"Server": "x", "Via": None, "CF-RAY": None, "Date": None, "Retry-After": None}}


class Stats(unittest.TestCase):
    def test_empty_is_null_not_zero(self):
        s = m.exchange_stats([])
        self.assertEqual(s["requests"], 0)
        self.assertIsNone(s["success_rate"])
        self.assertIsNone(s["response_time_median_s"])
        self.assertIsNone(s["response_time_p95_s"])
        self.assertIsNone(s["response_time_max_s"])

    def test_counts_and_times(self):
        ok = [dict(row(1, T0, 1, 2, 3, 4)["bitpin"], duration=d) for d in (0.1, 0.3, 0.5)]
        bad = [err_rec(403, T0), err_rec(403, T0), err_rec(502, T0), err_rec(418, T0), err_rec(None, T0)]
        s = m.exchange_stats(ok + bad)
        self.assertEqual((s["requests"], s["successes"], s["errors"]), (8, 3, 5))
        self.assertEqual((s["errors_403"], s["errors_502"], s["errors_other_http"], s["errors_no_http_response"]), (2, 1, 1, 1))
        self.assertAlmostEqual(s["success_rate"], 3 / 8)
        self.assertAlmostEqual(s["response_time_median_s"], 0.3)  # failures do not enter response time
        self.assertEqual(s["response_time_max_s"], 0.5)

    def test_all_failed_has_null_times(self):
        s = m.exchange_stats([err_rec(403, T0)])
        self.assertEqual(s["success_rate"], 0.0)
        self.assertIsNone(s["response_time_median_s"])

    def make_two_hour_rows(self):
        base = (int(T0 // 3600) + 1) * 3600.0  # start of an hour
        rows = []
        for i in range(240):  # 15 s steps over 1 hour
            rows.append(row(i + 1, base + 15 * i, 289900, 290000, 290100, 290200))
        for i in range(240):  # second hour: Nobitex blocked half of the time
            r = row(241 + i, base + 3600 + 15 * i, 289900, 290000, 290100, 290200)
            if i % 2 == 0:
                r["nobitex"] = err_rec(403 if i % 4 == 0 else 502, base + 3600 + 15 * i)
            rows.append(r)
        return base, rows

    def test_hourly_report(self):
        base, rows = self.make_two_hour_rows()
        pairs = m.prepare_pairs(rows, D(1), D(1))
        hourly = m.hourly_report(rows, pairs, 15.0)
        self.assertEqual(len(hourly), 2)
        h1, h2 = hourly
        self.assertEqual(h1["nobitex"]["requests"], 240)
        self.assertEqual(h1["nobitex"]["errors"], 0)
        self.assertEqual(h1["nobitex"]["success_rate"], 1.0)
        self.assertEqual(h2["nobitex"]["requests"], 240)
        self.assertEqual(h2["nobitex"]["errors_403"], 60)
        self.assertEqual(h2["nobitex"]["errors_502"], 60)
        self.assertEqual(h2["nobitex"]["success_rate"], 0.5)
        self.assertEqual(h2["bitpin"]["success_rate"], 1.0)
        self.assertEqual(h2["valid_pairs"], 120)
        self.assertEqual(h2["pairs"], 240)
        self.assertGreater(h1["coverage_pct"], 95)
        self.assertAlmostEqual(h2["coverage_pct"], 50.0, delta=2.0)

    def test_hour_without_valid_data_has_zero_coverage_but_null_times(self):
        base = (int(T0 // 3600) + 1) * 3600.0
        rows = []
        for i in range(40):
            r = row(i + 1, base + 15 * i, 289900, 290000, 0, 0)
            r["nobitex"] = err_rec(403, base + 15 * i)
            rows.append(r)
        pairs = m.prepare_pairs(rows, D(1), D(1))
        h = m.hourly_report(rows, pairs, 15.0)[0]
        self.assertEqual(h["valid_pairs"], 0)
        self.assertEqual(h["coverage_pct"], 0.0)
        self.assertIsNone(h["nobitex"]["response_time_median_s"])
        self.assertEqual(h["nobitex"]["success_rate"], 0.0)

    def test_hourly_empty_input(self):
        self.assertEqual(m.hourly_report([], [], 15.0), [])

    def test_error_samples_distinct_and_limited(self):
        rows = []
        for i in range(20):
            r = row(i + 1, T0 + i, 289900, 290000, 0, 0)
            r["nobitex"] = err_rec(403, T0 + i, body="same")
            rows.append(r)
        rows[3]["nobitex"] = err_rec(502, T0 + 3, body="gateway")
        smp = m.error_samples(rows)
        self.assertEqual([x["http"] for x in smp["nobitex"]], [403, 502])
        self.assertEqual(smp["bitpin"], [])


class ErrorsAreInvalidData(unittest.TestCase):
    def make_rows(self):
        rows = edge_rows(12, 3000)
        for i in (3, 4, 5, 6):
            rows[i]["nobitex"] = err_rec(403, rows[i]["bitpin"]["recv_epoch"])
        return rows

    def test_error_pairs_invalid_and_no_prices(self):
        pairs = m.prepare_pairs(self.make_rows(), D(1), D(1))
        bad = [p for p in pairs if p["status"] != "OK"]
        self.assertEqual(len(bad), 4)
        for p in bad:
            self.assertEqual(p["status"], "FETCH_ERROR_NOBITEX")
            self.assertIsNone(p["nb"])
            self.assertIsNone(p["bp"])

    def test_error_run_breaks_episode_and_never_trades_on_errors(self):
        _, rs = run(self.make_rows())
        r = pick(rs, "prefunded_ideal", 500_000)
        self.assertIn("FETCH_ERROR_NOBITEX", r.rej["buy_bitpin_sell_nobitex"])
        for t in r.trades:
            self.assertNotIn(t["entry_t"], [x["bitpin"]["recv_epoch"] for x in self.make_rows()[3:7]])

    def test_samples_csv_leaves_error_rows_blank(self):
        with tempfile.TemporaryDirectory() as d:
            inp = Path(d) / "s.jsonl"
            inp.write_text("\n".join(json.dumps(r) for r in self.make_rows()))
            m.analyze(EndToEnd().make_args(d, [str(inp)]))
            import csv as _csv
            with open(Path(d) / "out" / "samples.csv", encoding="utf-8", newline="") as fh:
                rows = list(_csv.DictReader(fh))
            bad = [r for r in rows if r["status"] == "FETCH_ERROR_NOBITEX"]
            self.assertEqual(len(bad), 4)
            for r in bad:
                for col in ("bitpin_bid", "bitpin_ask", "nobitex_bid", "nobitex_ask", "edge_buy_bitpin_sell_nobitex_pct"):
                    self.assertEqual(r[col], "", col)  # null, not 0

    def test_all_blocked_run_still_writes_hourly_and_samples(self):
        base = (int(T0 // 3600) + 1) * 3600.0
        rows = []
        for i in range(30):
            r = row(i + 1, base + 15 * i, 289900, 290000, 0, 0)
            r["nobitex"] = err_rec(403, base + 15 * i, body="Access denied")
            rows.append(r)
        with tempfile.TemporaryDirectory() as d:
            inp = Path(d) / "s.jsonl"
            inp.write_text("\n".join(json.dumps(r) for r in rows))
            rep = m.analyze(EndToEnd().make_args(d, [str(inp)]))
            self.assertIn("fatal", rep)
            self.assertEqual(rep["hourly"][0]["nobitex"]["errors_403"], 30)
            self.assertEqual(rep["hourly"][0]["valid_pairs"], 0)
            self.assertIsNone(rep["hourly"][0]["nobitex"]["response_time_median_s"])
            md = (Path(d) / "out" / "report.md").read_text()
            self.assertIn("Access denied", md)
            self.assertIn("N/A", md)
            self.assertTrue((Path(d) / "out" / "hourly.csv").exists())
            self.assertNotIn("scenarios", rep)

    def test_hourly_csv_nulls_are_blank(self):
        base, rows = Stats().make_two_hour_rows()
        for r in rows[:40]:
            r["nobitex"] = err_rec(403, r["bitpin"]["recv_epoch"])
        with tempfile.TemporaryDirectory() as d:
            inp = Path(d) / "s.jsonl"
            inp.write_text("\n".join(json.dumps(r) for r in rows))
            m.analyze(EndToEnd().make_args(d, [str(inp)]))
            import csv as _csv
            with open(Path(d) / "out" / "hourly.csv", encoding="utf-8", newline="") as fh:
                out = list(_csv.DictReader(fh))
            self.assertEqual(len(out), 2)
            self.assertEqual(out[0]["nobitex_errors_403"], "40")
            self.assertEqual(out[0]["bitpin_requests"], "240")

    def test_hourly_markdown_na(self):
        hourly = m.hourly_report(*self._pairs(), 15.0)
        md = "\n".join(m.render_hourly_markdown(hourly))
        self.assertIn("N/A", md)

    def _pairs(self):
        rows = []
        for i in range(10):
            r = row(i + 1, T0 + 15 * i, 289900, 290000, 0, 0)
            r["nobitex"] = err_rec(403, T0 + 15 * i)
            rows.append(r)
        return rows, m.prepare_pairs(rows, D(1), D(1))


class LatencySplit(unittest.TestCase):
    def test_three_separate_latency_families(self):
        ok = [dict(row(1, T0, 1, 2, 3, 4)["bitpin"], duration=d) for d in (0.1, 0.3, 0.5)]
        bad = [err_rec(403, T0, dur=0.05), err_rec(502, T0, dur=0.07), err_rec(None, T0, dur=15.0)]
        s = m.exchange_stats(ok + bad)
        self.assertAlmostEqual(s["response_time_median_s"], 0.3)  # successful responses only
        self.assertEqual(s["response_time_max_s"], 0.5)
        self.assertAlmostEqual(s["http_response_time_median_s"], 0.1)  # [0.05, 0.07, 0.1, 0.3, 0.5]
        self.assertEqual(s["http_response_time_max_s"], 0.5)  # the 15 s timeout is NOT latency
        self.assertEqual(s["time_to_failure_no_http_median_s"], 15.0)
        self.assertEqual(s["time_to_failure_no_http_max_s"], 15.0)
        self.assertEqual(s["errors_no_http_response"], 1)

    def test_timeouts_never_enter_http_latency(self):
        s = m.exchange_stats([err_rec(None, T0, dur=15.0), err_rec(None, T0, dur=15.0)])
        self.assertIsNone(s["http_response_time_median_s"])
        self.assertIsNone(s["http_response_time_p95_s"])
        self.assertIsNone(s["response_time_median_s"])
        self.assertEqual(s["time_to_failure_no_http_median_s"], 15.0)
        self.assertEqual(s["errors_no_http_response"], 2)

    def test_no_failures_means_null_time_to_failure(self):
        ok = [dict(row(1, T0, 1, 2, 3, 4)["bitpin"], duration=0.2)]
        s = m.exchange_stats(ok)
        self.assertIsNone(s["time_to_failure_no_http_median_s"])
        self.assertEqual(s["errors_no_http_response"], 0)

    def test_only_403_has_http_latency_but_no_success_latency(self):
        s = m.exchange_stats([err_rec(403, T0, dur=0.1), err_rec(403, T0, dur=0.3)])
        self.assertIsNone(s["response_time_median_s"])
        self.assertAlmostEqual(s["http_response_time_median_s"], 0.2)
        self.assertEqual(s["errors_403"], 2)

    def test_parse_error_is_http_response_with_latency(self):
        rec = {"ok": False, "http": 200, "error": "PARSE: x", "duration": 0.4, "recv_epoch": T0, "request_epoch": T0}
        s = m.exchange_stats([rec])
        self.assertEqual(s["errors_parse"], 1)
        self.assertEqual(s["errors_other_http"], 0)
        self.assertEqual(s["errors_no_http_response"], 0)
        self.assertAlmostEqual(s["http_response_time_median_s"], 0.4)

    def test_hourly_and_markdown_use_the_split(self):
        base = (int(T0 // 3600) + 1) * 3600.0
        rows = []
        for i in range(10):
            r = row(i + 1, base + 15 * i, 289900, 290000, 290100, 290200)
            if i % 2:
                r["nobitex"] = err_rec(403, base + 15 * i, dur=0.05)
            else:
                r["nobitex"]["duration"] = 0.4
            rows.append(r)
        pairs = m.prepare_pairs(rows, D(1), D(1))
        h = m.hourly_report(rows, pairs, 15.0)[0]
        self.assertIsNotNone(h["nobitex"]["http_response_time_median_s"])
        self.assertLess(h["nobitex"]["http_response_time_median_s"], h["nobitex"]["response_time_median_s"])
        cols = m.hourly_csv_rows([h])[0]
        for k in ("nobitex_http_response_time_median_s", "nobitex_time_to_failure_no_http_median_s", "nobitex_errors_no_http_response"):
            self.assertIn(k, cols)
            self.assertIn(k, m.HOURLY_FIELDS)
        md = "\n".join(m.render_hourly_markdown([h]) + m.render_fetch_markdown({"stats": {"nobitex": h["nobitex"]}}))
        self.assertIn("ALL HTTP responses", md)
        self.assertIn("time-to-failure", md)


def timeout_rec(t):
    return {"ok": False, "http": None, "error": "TimeoutError: x", "recv_epoch": None, "request_epoch": t,
            "duration": 15.0, "error_body": None, "response_headers": {}}


class NoResponseSamples(unittest.TestCase):
    def rows_with_double_timeout(self, idx=(4, 5), n=10):
        rows = edge_rows(n, 3000)
        for i in idx:
            t = rows[i]["bitpin"]["recv_epoch"]
            rows[i]["bitpin"] = timeout_rec(t)
            rows[i]["nobitex"] = timeout_rec(t)
        return rows

    def test_sample_keeps_its_position_in_time(self):
        rows = self.rows_with_double_timeout()
        pairs = m.prepare_pairs(rows, D(1), D(1))
        self.assertEqual([p["seq"] for p in pairs], list(range(1, 11)))
        self.assertEqual([p["status"] for p in pairs].count("FETCH_ERROR_BITPIN"), 2)
        self.assertEqual(pairs[4]["t"], rows[4]["bitpin"]["request_epoch"])
        self.assertTrue(all(p["t"] is not None for p in pairs))

    def test_never_valid_and_no_prices(self):
        for p in m.prepare_pairs(self.rows_with_double_timeout(), D(1), D(1)):
            if p["seq"] in (5, 6):
                self.assertNotEqual(p["status"], "OK")
                self.assertIsNone(p["bp"])
                self.assertIsNone(p["nb"])

    def test_two_consecutive_failures_split_the_episode_at_the_right_place(self):
        _, rs = run(self.rows_with_double_timeout())
        r = pick(rs, "prefunded_ideal", 500_000)
        d = "buy_bitpin_sell_nobitex"
        self.assertEqual(r.rej[d].get("FETCH_ERROR_BITPIN"), 2)
        self.assertEqual([e["n_positive"] for e in r.episodes], [4, 4])
        self.assertEqual(r.episodes[0]["outcome"], "TRADED")
        self.assertEqual(r.episodes[1]["outcome"], "REARM_COOLDOWN")

    def test_failed_sample_is_not_a_trade_entry(self):
        _, rs = run(self.rows_with_double_timeout())
        failed_ts = {rows_t for rows_t in [self.rows_with_double_timeout()[i]["bitpin"]["request_epoch"] for i in (4, 5)]}
        for r in rs:
            for t in r.trades:
                self.assertNotIn(t["entry_t"], failed_ts)

    def test_hourly_pair_count_matches_request_count(self):
        rows = self.rows_with_double_timeout()
        pairs = m.prepare_pairs(rows, D(1), D(1))
        h = m.hourly_report(rows, pairs, 15.0)[0]
        self.assertEqual(h["pairs"], 10)
        self.assertEqual(h["bitpin"]["requests"], 10)
        self.assertEqual(h["valid_pairs"], 8)
        self.assertEqual(h["bitpin"]["errors_no_http_response"], 2)

    def test_coverage_counts_invalid_intervals(self):
        pairs = m.prepare_pairs(self.rows_with_double_timeout(), D(1), D(1))
        cov = m.calculate_coverage(pairs, 15.0)
        self.assertGreater(cov["invalid_intervals"], 0)
        self.assertLess(cov["coverage_pct"], 100.0)
        self.assertEqual(cov["gap_count"], 0)  # positions are real, so this is invalid data, not a hole

    def test_partial_failure_time_uses_both_sides(self):
        rows = edge_rows(3, 3000)
        rows[1]["nobitex"] = timeout_rec(rows[1]["bitpin"]["recv_epoch"] + 10.0)
        p = m.prepare_pairs(rows, D(1), D(1))[1]
        self.assertEqual(p["status"], "FETCH_ERROR_NOBITEX")
        self.assertAlmostEqual(p["t"], rows[1]["bitpin"]["recv_epoch"] + 5.0)

    def test_legacy_row_without_any_time_is_counted_not_dropped(self):
        rows = edge_rows(5, 3000)
        for side_name in ("bitpin", "nobitex"):
            rows[2][side_name] = {"ok": False, "http": None, "error": "TimeoutError: old", "recv_epoch": None}
        pairs = m.prepare_pairs(rows, D(1), D(1))
        self.assertEqual(len(pairs), 5)
        self.assertEqual(sum(1 for p in pairs if p["t"] is None), 1)
        with tempfile.TemporaryDirectory() as d:
            inp = Path(d) / "s.jsonl"
            inp.write_text("\n".join(json.dumps(r) for r in rows))
            rep = m.analyze(EndToEnd().make_args(d, [str(inp)]))
            self.assertEqual(rep["pairs_without_time"], 1)
            self.assertEqual(rep["pairs_total"], 5)
            self.assertEqual(rep["pair_status_counts"]["FETCH_ERROR_BITPIN"], 1)

    def test_valid_pair_time_is_unchanged(self):
        rows = edge_rows(3, 3000)
        for r, p in zip(rows, m.prepare_pairs(rows, D(1), D(1))):
            self.assertEqual(p["t"], (r["bitpin"]["recv_epoch"] + r["nobitex"]["recv_epoch"]) / 2)


class IntervalFromMetadata(unittest.TestCase):
    def args(self, inputs, hint=None):
        a = EndToEnd().make_args(tempfile.gettempdir(), inputs)
        a.interval_hint = hint
        return a

    def write(self, d, name, interval, rows=None):
        path = Path(d) / name
        path.write_text("\n".join(json.dumps(r) for r in (rows or edge_rows(4, 3000))))
        if interval is not None:
            Path(str(path) + ".meta.json").write_text(json.dumps({"interval_seconds": interval}))
        return str(path)

    def test_metadata_used(self):
        with tempfile.TemporaryDirectory() as d:
            self.assertEqual(m.resolve_interval(self.args([self.write(d, "a.jsonl", 30.0)])), (30.0, "metadata"))

    def test_explicit_hint_wins(self):
        with tempfile.TemporaryDirectory() as d:
            v, src = m.resolve_interval(self.args([self.write(d, "a.jsonl", 30.0)], hint=20.0))
            self.assertEqual(v, 20.0)
            self.assertIn("argument", src)

    def test_default_when_no_or_bad_metadata(self):
        with tempfile.TemporaryDirectory() as d:
            self.assertEqual(m.resolve_interval(self.args([self.write(d, "a.jsonl", None)])),
                             (m.DEFAULT_INTERVAL_SECONDS, "default (no usable metadata)"))
            for bad in (-5, 0, "30", True, None):
                self.assertEqual(m.resolve_interval(self.args([self.write(d, "b.jsonl", bad)]))[0], m.DEFAULT_INTERVAL_SECONDS)
            Path(str(Path(d) / "c.jsonl") + ".meta.json").write_text("{not json")
            self.assertEqual(m.resolve_interval(self.args([str(Path(d) / "c.jsonl")]))[0], m.DEFAULT_INTERVAL_SECONDS)

    def test_conflicting_chunks_use_largest_and_say_so(self):
        with tempfile.TemporaryDirectory() as d:
            v, src = m.resolve_interval(self.args([self.write(d, "a.jsonl", 15.0), self.write(d, "b.jsonl", 30.0)]))
            self.assertEqual(v, 30.0)
            self.assertIn("disagree", src)

    def test_analyze_30s_run_is_fully_covered_only_with_metadata(self):
        rows = edge_rows(20, 3000, step=30.0)
        with tempfile.TemporaryDirectory() as d:
            inp = self.write(d, "s.jsonl", 30.0, rows)
            a = EndToEnd().make_args(d, [inp])
            a.interval_hint = None
            rep = m.analyze(a)
            self.assertEqual(rep["interval_seconds_used"], 30.0)
            self.assertEqual(rep["interval_source"], "metadata")
            self.assertEqual(rep["coverage"]["gap_count"], 0)
            self.assertAlmostEqual(rep["coverage"]["coverage_pct"], 100.0)
            a2 = EndToEnd().make_args(d, [inp])  # explicit 15 s => the 30 s steps look like gaps
            a2.out_dir = str(Path(d) / "out2")
            rep2 = m.analyze(a2)
            self.assertGreater(rep2["coverage"]["gap_count"], 0)

    def test_cli_default_reads_metadata(self):
        rows = edge_rows(10, 3000, step=30.0)
        with tempfile.TemporaryDirectory() as d:
            inp = self.write(d, "s.jsonl", 30.0, rows)
            m.main(["analyze", "--input", inp, "--out-dir", str(Path(d) / "o")])
            rep = json.loads((Path(d) / "o" / "report.json").read_text())
            self.assertEqual(rep["interval_seconds_used"], 30.0)
            self.assertEqual(rep["coverage"]["gap_count"], 0)

    def test_collect_meta_interval_matches_effective_interval(self):
        st = {"t": 0.0}

        def sleeper(s):
            st["t"] += s

        def fetch(name, url):
            rec = {"ok": True, "http": 200, "error": None, "recv_epoch": T0, "retry_after": None}
            rec.update(book(289900, 290000))
            if name == "nobitex":
                rec["last_update_ms"] = T0 * 1000
            return rec
        with tempfile.TemporaryDirectory() as d:
            out = str(Path(d) / "x.jsonl")
            args = type("A", (), {"out": out, "duration_seconds": 30.0, "interval": 1.0})()
            m.collect(args, fetcher=fetch, sleeper=sleeper, clock=lambda: st["t"])
            meta = json.loads(Path(out + ".meta.json").read_text())
            self.assertEqual(meta["interval_seconds"], m.MIN_INTERVAL_SECONDS)


class FileHandling(unittest.TestCase):
    def test_every_open_call_is_managed_by_with(self):
        import ast
        for path in (Path(m.__file__), Path(__file__)):
            tree = ast.parse(path.read_text(encoding="utf-8"))
            managed = {id(item.context_expr) for node in ast.walk(tree) if isinstance(node, ast.With) for item in node.items}
            for node in ast.walk(tree):
                if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id == "open":
                    self.assertIn(id(node), managed, "%s line %d: open() without with" % (path.name, node.lineno))


class Safety(unittest.TestCase):
    def test_source_has_no_trading_or_credentials(self):
        import ast
        tree = ast.parse(Path(m.__file__).read_text())
        for node in ast.walk(tree):  # drop docstrings
            if isinstance(node, (ast.Module, ast.FunctionDef, ast.ClassDef)) and ast.get_docstring(node):
                node.body = node.body[1:] or [ast.Pass()]
        code = ast.unparse(tree).lower().replace("'", '"')
        for bad in ("authorization", "api_key", "apikey", "secret", "method=\"post\"", "/orders", "withdraw/", "getenv"):
            self.assertNotIn(bad, code, bad)
        self.assertIn('method="get"', code)
        # the only environment access allowed: GITHUB_ACTIONS (decides whether the runner IP is recorded)
        self.assertEqual(code.count("os.environ"), 1)
        self.assertIn('os.environ.get("github_actions")', code)


if __name__ == "__main__":
    unittest.main()
