"""Offline tests. Real-data tests run when CANDLE_DATA_DIR points to a run."""
import csv
import json
import os
from datetime import timedelta
from decimal import Decimal
from pathlib import Path

import pytest

import tabdeal_futures_candle_builder as b

S = "BTC_USDT"
T0 = b.parse_time("2026-01-01T10:00:00+00:00")
COVER = {S: {"live": [(T0, T0 + timedelta(hours=1))], "gaps": []}}


def write(tmp_path, rows):
    """rows: (seconds after T0, sequence, price, amount, conflict[, receive_delay])."""
    path = tmp_path / "trades.csv"
    with open(path, "w", newline="", encoding="utf-8") as handle:
        out = csv.writer(handle)
        out.writerow(["symbol", "sequence", "trade_time_utc", "price", "amount",
                      "received_utc", "sequence_conflict"])
        for item in rows:
            sec, seq, price, amount, conflict, *delay = item
            when = T0 + timedelta(seconds=sec)
            received = when + timedelta(seconds=(delay[0] if delay else 0))
            out.writerow([S, seq, when.isoformat(), price, amount,
                          received.isoformat(), conflict])
    return b.load_trades(path)


def test_ohlcv_sorting_and_conflict_rows(tmp_path):
    trades = write(tmp_path, [(30, 3, "12", "0.1", 0), (10, 1, "10", "0.2", 0),
                              (10, 1, "15", "0.3", 1), (20, 2, "9", "0.1", 0),
                              (10, 1, "15", "0.3", 0)])
    (c,) = b.build_candles(trades, COVER, 1)
    assert [str(c[k]) for k in ("open", "high", "low", "close")] == ["10", "15", "9", "12"]
    assert c["volume"] == Decimal("1.0")
    assert (c["trade_count"], c["conflict_rows"]) == (5, 1)


def test_utc_boundaries(tmp_path):
    trades = write(tmp_path, [(59.999999, 1, "1", "1", 0), (60, 2, "2", "1", 0)])
    first, second = b.build_candles(trades, COVER, 1)
    assert first["close_time_utc"] == second["open_time_utc"]
    assert (first["trade_count"], second["trade_count"]) == (1, 1)


def test_partial_and_gapped_windows_are_flagged(tmp_path):
    trades = write(tmp_path, [(5, 1, "1", "1", 0), (65, 2, "1", "1", 0),
                              (125, 3, "1", "1", 0)])
    cover = {S: {"live": [(T0 + timedelta(seconds=1), T0 + timedelta(seconds=150))],
                 "gaps": [(T0 + timedelta(seconds=70), T0 + timedelta(seconds=110))]}}
    reasons = [c["incomplete_reason"] for c in b.build_candles(trades, cover, 1)]
    assert reasons == ["not_fully_connected", "receive_gap", "not_fully_connected"]


def test_disconnect_and_reconnect_inside_candle_marks_it_incomplete():
    cover = {S: {"live": [(T0, T0 + timedelta(seconds=25)),
                          (T0 + timedelta(seconds=35), T0 + timedelta(minutes=1))],
                 "gaps": []}}
    assert b.incomplete_reason(T0, T0 + timedelta(minutes=1), cover[S]) == "not_fully_connected"


def test_load_coverage_records_separate_reconnect_intervals(tmp_path):
    (tmp_path / "report.json").write_text(json.dumps({
        "started_utc": T0.isoformat(), "actual_seconds": 120,
        "symbols": {S: {"receive_gaps": []}},
    }), encoding="utf-8")
    (tmp_path / "events.jsonl").write_text("\n".join([
        json.dumps({"symbol": S, "time_utc": T0.isoformat(), "event": "subscribed"}),
        json.dumps({"symbol": S, "time_utc": (T0 + timedelta(seconds=25)).isoformat(), "event": "disconnected"}),
        json.dumps({"symbol": S, "time_utc": (T0 + timedelta(seconds=35)).isoformat(), "event": "subscribed"}),
    ]) + "\n", encoding="utf-8")
    coverage = b.load_coverage(tmp_path)
    assert coverage[S]["live"] == [
        (T0, T0 + timedelta(seconds=25)),
        (T0 + timedelta(seconds=35), T0 + timedelta(seconds=120)),
    ]


def test_candle_is_not_usable_before_it_closes(tmp_path):
    (c,) = b.build_candles(write(tmp_path, [(5, 1, "1", "1", 0)]), COVER, 1)
    assert b.usable_at([c], T0 + timedelta(seconds=61.9)) == []
    assert b.usable_at([c], T0 + timedelta(seconds=62)) == [c]


def test_late_trade_delays_candle_availability(tmp_path):
    # Trade occurred in the first minute but arrived ten seconds after close.
    trades = write(tmp_path, [(5, 1, "10", "1", 0), (20, 2, "11", "2", 0, 50)])
    (c,) = b.build_candles(trades, COVER, 1)
    late_received = T0 + timedelta(seconds=70)
    assert b.parse_time(c["available_utc"]) == late_received
    assert b.usable_at([c], T0 + timedelta(seconds=69.999)) == []
    assert b.usable_at([c], late_received) == [c]


def test_empty_window_gets_no_candle(tmp_path):
    cover = {S: {"live": [(T0, T0 + timedelta(minutes=3))], "gaps": []}}
    candles = b.build_candles(
        write(tmp_path, [(5, 1, "1", "1", 0), (125, 2, "1", "1", 0)]), cover, 1)
    assert len(candles) == 2 and b.empty_windows(candles, cover, 1) == 1


@pytest.mark.parametrize("bad", [-1, 2, 3, 99])
def test_invalid_sequence_conflict_is_rejected(tmp_path, bad):
    with pytest.raises(ValueError, match="sequence_conflict must be 0 or 1"):
        write(tmp_path, [(5, 1, "1", "1", bad)])


def test_bad_row_stops_the_build(tmp_path):
    with pytest.raises(ValueError, match="line 2"):
        write(tmp_path, [(5, 1, "-1", "1", 0)])


def test_naive_now_is_rejected():
    with pytest.raises(ValueError, match="timezone-aware"):
        b.usable_at([], T0.replace(tzinfo=None))


# ---- real collector output ----
DATA = os.getenv("CANDLE_DATA_DIR")
real = pytest.mark.skipif(not DATA, reason="CANDLE_DATA_DIR is not set")


@pytest.fixture(scope="module")
def run():
    return b.load_trades(Path(DATA) / "trades.csv"), b.load_coverage(Path(DATA))


@real
@pytest.mark.parametrize("minutes", b.TIMEFRAMES)
def test_real_data_matches_independent_calculation(run, minutes):
    """Recompute from raw CSV independently of builder grouping."""
    with open(Path(DATA) / "trades.csv", newline="", encoding="utf-8") as handle:
        raw = list(csv.DictReader(handle))
    expected = {}
    for index, row in enumerate(raw):
        day, clock = row["trade_time_utc"][:19].split("T")
        hour, minute = int(clock[:2]), int(clock[3:5])
        key = (row["symbol"], f"{day}T{hour:02}:{minute - minute % minutes:02}:00+00:00")
        expected.setdefault(key, []).append(
            (row["trade_time_utc"][:-6].ljust(26, "0"), int(row["sequence"]), index, row))
    candles = b.build_candles(*run, minutes)
    assert {(c["symbol"], c["open_time_utc"]) for c in candles} == set(expected)
    for c in candles:
        rows = [x[3] for x in sorted(expected[c["symbol"], c["open_time_utc"]],
                                     key=lambda x: x[:3])]
        prices = [Decimal(r["price"]) for r in rows]
        assert (c["open"], c["high"], c["low"], c["close"]) == (
            prices[0], max(prices), min(prices), prices[-1])
        assert c["volume"] == sum(Decimal(r["amount"]) for r in rows)
        assert c["trade_count"] == len(rows)
        assert c["conflict_rows"] == sum(int(r["sequence_conflict"]) for r in rows)
    assert sum(c["trade_count"] for c in candles) == len(raw)


@real
@pytest.mark.parametrize("minutes", b.TIMEFRAMES)
def test_real_data_has_no_lookahead(run, minutes):
    """Independently verify availability includes every trade's receive time."""
    trades, coverage = run
    candles = b.build_candles(trades, coverage, minutes)
    with open(Path(DATA) / "trades.csv", newline="", encoding="utf-8") as handle:
        raw = list(csv.DictReader(handle))
    for candle in candles:
        start = b.parse_time(candle["open_time_utc"])
        end = b.parse_time(candle["close_time_utc"])
        received = [b.parse_time(row["received_utc"]) for row in raw
                    if row["symbol"] == candle["symbol"]
                    and start <= b.parse_time(row["trade_time_utc"]) < end]
        expected_available = max([end + b.GRACE, *received])
        available = b.parse_time(candle["available_utc"])
        assert available == expected_available
        assert b.usable_at([candle], available - timedelta(microseconds=1)) == []
        if candle["is_complete"]:
            assert b.usable_at([candle], available) == [candle]
