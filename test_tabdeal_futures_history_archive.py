import csv
import itertools
import json
import random
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

import tabdeal_futures_history_archive as a

T0 = datetime(2026, 1, 1, 10, 0, tzinfo=timezone.utc)


def make_run(root: Path, name: str, trades, start=T0, seconds=600, gaps=None):
    folder = root / name
    folder.mkdir()
    with (folder / "trades.csv").open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=[
            "symbol", "sequence", "trade_time_utc", "price", "amount",
            "received_utc", "sequence_conflict",
        ])
        w.writeheader()
        for sec, seq, price in trades:
            when = start + timedelta(seconds=sec)
            w.writerow({
                "symbol": "BTC_USDT", "sequence": seq,
                "trade_time_utc": when.isoformat(), "price": price, "amount": "1",
                "received_utc": (when + timedelta(seconds=1)).isoformat(),
                "sequence_conflict": 0,
            })
    events = [
        {"symbol": "BTC_USDT", "time_utc": start.isoformat(), "event": "subscribed"},
    ]
    (folder / "events.jsonl").write_text(
        "\n".join(json.dumps(x) for x in events) + "\n", encoding="utf-8"
    )
    report = {
        "started_utc": start.isoformat(), "actual_seconds": seconds,
        "status": "completed",
        "symbols": {"BTC_USDT": {"receive_gaps": gaps or [],
                                 "trades_written": len(trades)}},
    }
    (folder / "report.json").write_text(json.dumps(report), encoding="utf-8")
    return folder


def test_reconcile_overlapping_runs_keeps_max_multiplicity():
    def row(run, line, occurrence=1):
        return {
            "symbol": "BTC_USDT", "sequence": 7,
            "trade_time_utc": T0.isoformat(), "updated_raw": "x",
            "price": "10", "amount": "1", "side_name": "BUY",
            "received_utc": (T0 + timedelta(seconds=line)).isoformat(),
            "sequence_conflict": 0, "_trade_dt": T0,
            "_received_dt": T0 + timedelta(seconds=line),
            "_signature": ("BTC_USDT", 7, T0.isoformat(), "x", "10", "1", "BUY"),
            "_run": run, "_line": line,
        }
    runs = [
        {"trades": [row("a", 1), row("a", 2)]},
        {"trades": [row("b", 1)]},
    ]
    result = a.reconcile_trades(runs)
    assert len(result) == 2
    assert {r["source_runs"] for r in result} == {"a;b"}


def test_build_creates_timeframes_and_does_not_overwrite(tmp_path):
    source = make_run(tmp_path, "run1", [(5, 1, "10"), (65, 2, "12")])
    out = tmp_path / "archive"
    report = a.build([source], out)
    assert report["archive_trade_rows"] == 2
    assert (out / "candles_240m.csv").is_file()
    with pytest.raises(FileExistsError):
        a.build([source], out)


def test_candle_is_incomplete_when_coverage_does_not_cover_whole_window():
    trades = [{
        "symbol": "BTC_USDT", "sequence": 1, "_trade_dt": T0,
        "_received_dt": T0, "occurrence": 1, "price": "10",
        "amount": "1", "sequence_conflict": 0,
    }]
    candles = a.build_candles(
        trades,
        {"BTC_USDT": [(T0 + timedelta(seconds=1), T0 + timedelta(minutes=1))]},
        {}, 1,
    )
    assert candles[0]["is_complete"] == 0
    assert candles[0]["incomplete_reason"] == "not_fully_connected"


def test_receive_gap_marks_candle_incomplete():
    trades = [{
        "symbol": "BTC_USDT", "sequence": 1, "_trade_dt": T0,
        "_received_dt": T0, "occurrence": 1, "price": "10",
        "amount": "1", "sequence_conflict": 0,
    }]
    candles = a.build_candles(
        trades,
        {"BTC_USDT": [(T0, T0 + timedelta(minutes=1))]},
        {"BTC_USDT": [(T0 + timedelta(seconds=20), T0 + timedelta(seconds=30))]},
        1,
    )
    assert candles[0]["incomplete_reason"] == "receive_gap"


def test_timezone_naive_is_rejected():
    with pytest.raises(ValueError, match="timezone"):
        a.parse_time("2026-01-01T10:00:00")


# ---- independent tests for each fix ----

S = "BTC_USDT"


def read(path):
    with open(path, newline="", encoding="utf-8") as handle:
        return list(csv.DictReader(handle))


def edit_report(folder, change):
    report = json.loads((folder / "report.json").read_text())
    change(report)
    (folder / "report.json").write_text(json.dumps(report))


def raw_run(root, name, rows, start=T0, seconds=600):
    """rows: (trade second, sequence, price, amount, receive delay ms)."""
    folder = make_run(root, name, [], start=start, seconds=seconds)
    with (folder / "trades.csv").open("w", newline="") as handle:
        out = csv.writer(handle)
        out.writerow(["symbol", "sequence", "trade_time_utc", "price", "amount",
                      "received_utc", "sequence_conflict"])
        for sec, seq, price, amount, delay in rows:
            when = start + timedelta(seconds=sec)
            out.writerow([S, seq, when.isoformat(), price, amount,
                          (when + timedelta(milliseconds=delay)).isoformat(), 0])
    edit_report(folder, lambda r: r["symbols"][S].update(trades_written=len(rows)))
    return folder


def assert_nothing_left(tmp_path, out):
    assert not out.exists()
    assert not list(tmp_path.glob(".*partial*"))


def test_same_folder_name_is_not_summed(tmp_path):
    (tmp_path / "x").mkdir()
    (tmp_path / "y").mkdir()
    one = make_run(tmp_path / "x", "out", [(5, 1, "10")])
    two = make_run(tmp_path / "y", "out", [(5, 1, "10")], seconds=601)
    edit_report(two, lambda r: r.update(note="another run"))
    (two / "trades.csv").write_text(
        (two / "trades.csv").read_text().replace(",10,", ",10.0,"), newline="")
    report = a.build([one, two], tmp_path / "o")
    assert report["archive_trade_rows"] == 1
    assert read(tmp_path / "o" / "trades_archive.csv")[0]["source_runs"] == "0001-out;0002-out"


def test_duplicate_input_is_rejected(tmp_path):
    one = make_run(tmp_path, "a", [(5, 1, "10")])
    copy = make_run(tmp_path, "b", [(5, 1, "10")])
    for inputs in ([one, one], [one, copy]):
        with pytest.raises(ValueError, match="duplicate input"):
            a.build(inputs, tmp_path / "o")
        assert_nothing_left(tmp_path, tmp_path / "o")


def test_different_trades_sharing_a_sequence_are_kept(tmp_path):
    run = raw_run(tmp_path, "a", [(5, 1, "10", "1", 100), (5, 1, "10", "2", 101),
                                  (5, 1, "11", "1", 102), (5, 1, "11", "1", 103)])
    assert a.build([run], tmp_path / "o")["archive_trade_rows"] == 4


def test_ohlcv_values(tmp_path):
    run = raw_run(tmp_path, "a", [(30, 3, "12", "0.1", 100), (10, 1, "10", "0.2", 100),
                                  (20, 2, "15", "0.3", 100), (25, 4, "9", "0.4", 100)])
    a.build([run], tmp_path / "o")
    c = read(tmp_path / "o" / "candles_1m.csv")[0]
    assert [c[k] for k in ("open", "high", "low", "close", "volume", "trade_count")] == [
        "10", "15", "9", "12", "1", "4"]


@pytest.mark.parametrize("change,message", [
    (lambda f: (f / "trades.csv").write_text(
        "\n".join((f / "trades.csv").read_text().splitlines()[:2]) + "\n"),
     "trades_written"),
    (lambda f: (f / "trades.csv").write_text((f / "trades.csv").read_text().rstrip()),
     "cut off"),
    (lambda f: edit_report(f, lambda r: r["symbols"][S].pop("trades_written")),
     "trades_written"),
    (lambda f: edit_report(f, lambda r: r.pop("symbols")), "symbols"),
    (lambda f: edit_report(f, lambda r: r["symbols"][S].pop("receive_gaps")),
     "receive_gaps"),
    (lambda f: edit_report(f, lambda r: r["symbols"][S].update(
        receive_gaps=[{"from_utc": "bad", "to_utc": "bad"}])), "broken receive gap"),
    (lambda f: edit_report(f, lambda r: r["symbols"][S].update(
        receive_gaps=[{"from_utc": (T0 + timedelta(seconds=9)).isoformat(),
                       "to_utc": T0.isoformat()}])), "ends before"),
])
def test_damaged_input_stops_the_build(tmp_path, change, message):
    run = make_run(tmp_path, "a", [(5, 1, "10"), (30, 2, "20"), (50, 3, "30")])
    change(run)
    with pytest.raises(ValueError, match=message):
        a.build([run], tmp_path / "o")
    assert_nothing_left(tmp_path, tmp_path / "o")


@pytest.mark.parametrize("old,new,message", [
    ("10:00:06", "09:59:00", "before the trade"),
    ("10:00:06", "12:00:00", "outside the run"),
    (",0\r\n", ",2\r\n", "line 2: sequence_conflict"),
])
def test_bad_row_is_rejected(tmp_path, old, new, message):
    run = make_run(tmp_path, "a", [(5, 1, "10")])
    text = (run / "trades.csv").read_bytes().decode()
    (run / "trades.csv").write_bytes(text.replace(old, new).encode())
    with pytest.raises(ValueError, match=message):
        a.build([run], tmp_path / "o")


def test_run_without_trades_gives_no_coverage(tmp_path):
    partial = make_run(tmp_path, "a", [(5, 1, "10")], seconds=30)
    empty = make_run(tmp_path, "b", [], start=T0 + timedelta(seconds=20))
    a.build([partial, empty], tmp_path / "o")
    assert read(tmp_path / "o" / "candles_1m.csv")[0]["is_complete"] == "0"
    assert read(tmp_path / "o" / "empty_windows.csv") == []


@pytest.mark.parametrize("change", [
    {"status": "incomplete"}, {"status": None}, {"interrupted": True},
    {"stuck_threads": [S]},
])
def test_failed_run_keeps_trades_but_is_never_complete(tmp_path, change):
    run = make_run(tmp_path, "a", [(5, 1, "10")])
    edit_report(run, lambda r: r.update(change))
    report = a.build([run], tmp_path / "o")
    assert report["archive_trade_rows"] == 1
    assert report["candles"]["1"]["complete"] == 0


def test_rejected_trades_remove_coverage(tmp_path):
    run = make_run(tmp_path, "a", [(5, 1, "10")])
    edit_report(run, lambda r: r["symbols"][S].update(rejected_trades=1))
    assert a.build([run], tmp_path / "o")["candles"]["1"]["complete"] == 0


def test_two_partial_runs_do_not_add_up_to_complete(tmp_path):
    one = make_run(tmp_path, "a", [(5, 1, "10")], seconds=40)
    two = make_run(tmp_path, "b", [(45, 2, "11")], start=T0 + timedelta(seconds=30))
    a.build([one, two], tmp_path / "o")
    assert read(tmp_path / "o" / "candles_1m.csv")[0]["is_complete"] == "0"


def test_covering_run_that_missed_a_trade_is_flagged(tmp_path):
    full = make_run(tmp_path, "a", [(5, 1, "10")])
    other = make_run(tmp_path, "b", [(30, 2, "11")], start=T0 + timedelta(seconds=10))
    a.build([full, other], tmp_path / "o")
    assert read(tmp_path / "o" / "candles_1m.csv")[0]["incomplete_reason"] == "runs_disagree"


@pytest.mark.parametrize("swap", [False, True])
def test_order_within_a_sequence_across_runs(tmp_path, swap):
    one = raw_run(tmp_path, "a", [(5, 1, "10", "1", 100), (5, 1, "11", "1", 101),
                                  (5, 1, "12", "1", 102)])
    two = raw_run(tmp_path, "b", [(5, 1, "11", "1", 90), (5, 1, "12", "1", 91)],
                  seconds=601)
    a.build([two, one] if swap else [one, two], tmp_path / "o")
    c = read(tmp_path / "o" / "candles_1m.csv")[0]
    assert (c["open"], c["close"], c["trade_count"]) == ("10", "12", "3")


@pytest.mark.parametrize("own,other,expected", [
    ([1, 2], [2, 3], [1, 2, 3]), ([2, 3], [1, 2], [1, 2, 3]),
    ([1, 3], [1, 2, 3], [1, 2, 3]),
])
def test_merge_order(own, other, expected):
    assert a.merge_order([own, other]) == expected


@pytest.mark.parametrize("minutes", [60, 240])
def test_long_candle_boundaries(tmp_path, minutes):
    width = minutes * 60
    start = datetime(2026, 1, 1, 8, 0, tzinfo=timezone.utc)
    run = raw_run(tmp_path, "a", [
        (0, 1, "10", "1", 100), (width - 0.000001, 2, "11", "1", 100),
        (width, 3, "12", "1", 100)], start=start, seconds=2 * width)
    edit_report(run, lambda r: r.update(started_utc=(start - timedelta(seconds=1)).isoformat(),
                                        actual_seconds=2 * width + 1))
    events = {"symbol": S, "time_utc": start.isoformat(), "event": "subscribed"}
    (run / "events.jsonl").write_text(json.dumps(events) + "\n")
    a.build([run], tmp_path / "o")
    first, second = read(tmp_path / "o" / f"candles_{minutes}m.csv")
    assert first["close_time_utc"] == second["open_time_utc"]
    assert (first["trade_count"], second["trade_count"]) == ("2", "1")
    assert (first["is_complete"], second["is_complete"]) == ("1", "1")


def test_empty_windows_are_reported(tmp_path):
    run = make_run(tmp_path, "a", [(5, 1, "10"), (185, 2, "11")], seconds=240)
    report = a.build([run], tmp_path / "o")
    assert report["candles"]["1"]["empty_windows"] == 2
    ones = [r["open_time_utc"][14:16] for r in read(tmp_path / "o" / "empty_windows.csv")
            if r["timeframe_min"] == "1"]
    assert ones == ["01", "02"]


def test_input_hashes_are_recorded(tmp_path):
    import hashlib
    run = make_run(tmp_path, "a", [(5, 1, "10")])
    report = a.build([run], tmp_path / "o")
    for name, digest in report["input_runs"][0]["sha256"].items():
        assert digest == hashlib.sha256((run / name).read_bytes()).hexdigest()


@pytest.mark.parametrize("error", [OSError("disk full"), KeyboardInterrupt()])
def test_failure_while_writing_leaves_nothing(tmp_path, monkeypatch, error):
    run = make_run(tmp_path, "a", [(5, 1, "10")])

    def boom(*_):
        raise error

    monkeypatch.setattr(a, "archive_reason", boom)   # after files were opened
    with pytest.raises(type(error)):
        a.build([run], tmp_path / "o")
    assert_nothing_left(tmp_path, tmp_path / "o")
    monkeypatch.undo()
    assert a.build([run], tmp_path / "o")["archive_trade_rows"] == 1


def test_command_line(tmp_path, capsys):
    run = make_run(tmp_path, "a", [(5, 1, "10")])
    args = ["--input", str(run), "--output", str(tmp_path / "o")]
    assert a.main(args) == 0
    assert a.main(args) == 2
    assert "refusing to overwrite" in capsys.readouterr().err


# ---- merge order, conflict flags, coverage description ----

def test_consistent_partial_orders_are_not_broken():
    assert a.merge_with_status([["A", "B"], ["A", "C"], ["B", "C"]]) == (["A", "B", "C"], "")


@pytest.mark.parametrize("lists,status", [
    ([["A", "B"], ["B", "A"]], "conflict"),
    ([["A", "B", "C"], ["C", "A"]], "conflict"),
    ([["A", "B"], ["A", "C"]], "ambiguous"),
    ([["A"], ["B"]], "ambiguous"),
    ([["A", "B", "C"], ["A", "C"]], ""),
    ([["A", "B", "C"]], ""),
])
def test_merge_status_and_input_order_independence(lists, status):
    results = [a.merge_with_status(list(p)) for p in itertools.permutations(lists)]
    assert all(r == results[0] for r in results)
    assert results[0][1] == status
    assert sorted(results[0][0]) == sorted(set(sum(lists, [])))


def test_contradiction_follows_the_longest_run():
    order, status = a.merge_with_status([["B", "A"], ["A", "B", "C"]])
    assert (order, status) == (["A", "B", "C"], "conflict")


def occurrences(values):
    seen, items = {}, []
    for value in values:
        seen[value] = seen.get(value, 0) + 1
        items.append((value, seen[value]))
    return items


@pytest.mark.parametrize("part", ["XY", "YX", "XX", "Y"])
def test_identical_trades_in_a_partial_run_are_not_a_false_conflict(part):
    order, status = a.merge_with_status(
        [occurrences("XYX"), occurrences(part)], key=lambda i: i[0])
    assert ("".join(v for v, _ in order), status) == ("XYX", "")


@pytest.mark.parametrize("alphabet", ["ABCDEFG", "XYZ"])
def test_random_runs_of_one_true_order(alphabet):
    rng = random.Random(7)
    for _ in range(1500):
        if alphabet == "XYZ":            # many identical trades
            truth = [rng.choice(alphabet) for _ in range(rng.randint(2, 6))]
        else:
            truth = rng.sample(alphabet, rng.randint(2, 6))
        runs = []
        for _ in range(rng.randint(1, 4)):
            keep = sorted(rng.sample(range(len(truth)), rng.randint(1, len(truth))))
            runs.append(occurrences([truth[i] for i in keep]))
        order, status = a.merge_with_status(runs, key=lambda i: i[0])
        values = [v for v, _ in order]
        for value in set(alphabet):
            assert values.count(value) == max(
                sum(v == value for v, _ in run) for run in runs)
        if status == "" and len(values) == len(truth):
            assert values == truth       # "certain" must never be wrong
        if alphabet != "XYZ":
            assert status != "conflict"  # truthful runs cannot contradict
            for run in runs:
                assert a.is_subsequence(run, order)


def one_group(prices):
    return [(5, 1, price, "1", 100 + i) for i, price in enumerate(prices)]


def build_two(tmp_path, first, second, out="o"):
    one = raw_run(tmp_path, "a" + out, first)
    two = raw_run(tmp_path, "b" + out, second, seconds=601)
    report = a.build([one, two], tmp_path / out)
    return report, read(tmp_path / out / "candles_1m.csv")[0]


def test_contradicting_order_never_gives_a_complete_candle(tmp_path):
    report, c = build_two(tmp_path, one_group(["10", "12"]), one_group(["12", "10"]))
    assert (c["is_complete"], c["incomplete_reason"]) == ("0", "order_unverified")
    assert (c["high"], c["low"], c["volume"], c["trade_count"]) == ("12", "10", "2", "2")
    assert report["merge_quality"]["order_conflict_groups"] == 1


def test_input_order_does_not_change_ohlcv(tmp_path):
    one = raw_run(tmp_path, "a", one_group(["10", "12"]))
    two = raw_run(tmp_path, "b", one_group(["12", "10"]), seconds=601)
    a.build([one, two], tmp_path / "o1")
    a.build([two, one], tmp_path / "o2")
    for name in ("candles_1m.csv", "candles_240m.csv"):
        assert read(tmp_path / "o1" / name) == read(tmp_path / "o2" / name)


def test_uncertain_order_in_the_middle_of_a_candle_is_harmless(tmp_path):
    edge = [(1, 0, "9", "1", 100)], [(30, 2, "13", "1", 100)]
    report, c = build_two(tmp_path, edge[0] + one_group(["10", "12"]) + edge[1],
                          edge[0] + one_group(["12", "10"]) + edge[1])
    assert (c["open"], c["close"], c["is_complete"]) == ("9", "13", "1")
    assert report["merge_quality"]["order_conflict_groups"] == 1


def test_uncertain_order_at_one_price_is_harmless(tmp_path):
    first = [(5, 1, "10", "1", 100), (5, 1, "10", "2", 101)]
    _, c = build_two(tmp_path, first, first[::-1])
    assert (c["open"], c["close"], c["volume"], c["is_complete"]) == ("10", "10", "3", "1")


def with_flags(folder, flags):
    lines = (folder / "trades.csv").read_text().splitlines()
    for i, flag in enumerate(flags, 1):
        lines[i] = lines[i].rsplit(",", 1)[0] + f",{flag}"
    (folder / "trades.csv").write_text("\n".join(lines) + "\n")


@pytest.mark.parametrize("swap", [False, True])
def test_conflict_flags_of_all_runs_are_kept(tmp_path, swap):
    one = raw_run(tmp_path, "a", [(5, 1, "10", "1", 100), (5, 1, "11", "1", 101)])
    two = raw_run(tmp_path, "b", [(5, 1, "10", "1", 100), (5, 1, "11", "1", 101)],
                  seconds=601)
    with_flags(one, [0, 1])
    with_flags(two, [0, 0])
    report = a.build([two, one] if swap else [one, two], tmp_path / "o")
    rows = read(tmp_path / "o" / "trades_archive.csv")
    assert [r["sequence_conflict"] for r in rows] == ["0", "1"]
    assert [r["conflict_disagreement"] for r in rows] == ["0", "1"]
    assert sorted(v.split("=")[1] for v in rows[1]["conflict_by_run"].split(";")) == ["0", "1"]
    c = read(tmp_path / "o" / "candles_1m.csv")[0]
    assert (c["conflict_rows"], c["conflict_disagreement_rows"]) == ("1", "1")
    assert report["merge_quality"]["conflict_disagreement_rows"] == 1


def test_conflict_visible_only_after_merging_is_reported(tmp_path):
    build_two(tmp_path, [(5, 1, "10", "1", 100)], [(5, 1, "11", "1", 100)])
    rows = read(tmp_path / "o" / "trades_archive.csv")
    assert [r["sequence_versions"] for r in rows] == ["2", "2"]


def test_coverage_json_says_it_is_a_union(tmp_path):
    one = make_run(tmp_path, "a", [(5, 1, "10")], seconds=40)
    two = make_run(tmp_path, "b", [(45, 2, "11")], start=T0 + timedelta(seconds=30))
    a.build([one, two], tmp_path / "o")
    data = json.loads((tmp_path / "o" / "coverage.json").read_text())
    entry = data["symbols"][S]
    assert "NOT continuous coverage" in data["warning"]
    assert "live_intervals" not in entry
    assert len(entry["merged_live_intervals"]) == 1 and len(entry["merged_from_runs"]) == 2
    assert [len(r["live_intervals"]) for r in entry["per_run"]] == [1, 1]
