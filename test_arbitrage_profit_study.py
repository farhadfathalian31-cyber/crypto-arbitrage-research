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


class Safety(unittest.TestCase):
    def test_source_has_no_trading_or_credentials(self):
        import ast
        tree = ast.parse(Path(m.__file__).read_text())
        for node in ast.walk(tree):  # drop docstrings
            if isinstance(node, (ast.Module, ast.FunctionDef, ast.ClassDef)) and ast.get_docstring(node):
                node.body = node.body[1:] or [ast.Pass()]
        code = ast.unparse(tree).lower().replace("'", '"')
        for bad in ("authorization", "api_key", "apikey", "secret", "method=\"post\"", "/orders", "withdraw/", "os.environ", "getenv"):
            self.assertNotIn(bad, code, bad)
        self.assertIn('method="get"', code)


if __name__ == "__main__":
    unittest.main()
