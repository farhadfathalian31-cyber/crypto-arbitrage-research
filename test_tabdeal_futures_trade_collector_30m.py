"""Offline tests with synthetic messages. They do not contact Tabdeal."""
import csv
import json
import threading
import time

import tabdeal_futures_trade_collector_30m as c


def trade(seq=1, **extra):
    return {"price": "10", "amount": "2", "updated": 1_790_000_000, "sequence": seq,
            "side_name": "buy", "symbol": "BTC_USDT", **extra}


def test_time_conversion():
    assert c.to_utc(1_790_000_000) == c.to_utc(1_790_000_000_000)
    assert c.to_utc("2026-12-29T11:33:00+03:30").startswith("2026-12-29T08:03:00")
    assert c.to_utc("2026-12-29 11:33:00") == ""


def test_classification_duplicates_and_conflicts(tmp_path):
    store = c.Store(tmp_path / "out", ["BTC_USDT"])
    for msg in ({"trade": trade()}, {"trade": trade()}, {"trade": trade(price="11")},
                {"trade": [trade(5), trade(6, amount="0")]},
                {"order": {"id": 1}}, {"hello": 1}):
        store.message("BTC_USDT", json.dumps(msg), 1)
    store.message("BTC_USDT", "not json", 1)
    st = store.stats["BTC_USDT"]
    store.close()
    assert (st["messages"], st["trades_written"], st["duplicate_trades"]) == (7, 4, 0)
    assert (st["sequence_conflicts"], st["rejected_trades"], st["sequence_jumps"]) == (1, 1, 1)
    assert (st["order_messages"], st["other_messages"], st["non_json_messages"]) == (1, 1, 1)
    with open(tmp_path / "out" / "trades.csv") as f:
        assert len(list(csv.DictReader(f))) == 4


class FakeApp:
    """Sends one trade, then drops the connection."""

    def __init__(self, url, on_open, on_message, on_error, on_close):
        self.cb = (on_open, on_message, on_close)

    def send(self, symbol):
        self.symbol = symbol

    def run_forever(self, **_):
        on_open, on_message, on_close = self.cb
        on_open(self)
        on_message(self, json.dumps({"trade": trade()}))
        on_close(self, 1006, "dropped")

    def close(self):
        pass


def test_reconnects_and_reports(tmp_path):
    report = c.collect(tmp_path / "out", 2.5, ["BTC_USDT"], FakeApp)
    st = report["symbols"]["BTC_USDT"]
    assert st["connections_opened"] >= 2
    assert st["trades_written"] == 1 and st["duplicate_trades"] >= 1
    assert st["disconnects"] and report["status"] != "completed"
    assert (tmp_path / "out" / "report.json").exists()


# ---- one independent test per fix ----

S = "BTC_USDT"


def feed(tmp_path, *items):
    """Run items through a Store; return (stats, CSV rows, output directory)."""
    out = tmp_path / "out"
    store = c.Store(out, [S])
    for item in items:
        store.message(S, json.dumps({"trade": item}), 1)
    stats = store.stats[S]
    store.close()
    with open(out / "trades.csv") as handle:
        return stats, list(csv.DictReader(handle)), out


class Live:
    """Subscribes, sends one trade and stays connected until closed."""

    def __init__(self, url, on_open, on_message, on_error, on_close):
        self.on_open, self.on_message = on_open, on_message
        self.on_error, self.on_close = on_error, on_close
        self.closed = threading.Event()

    def send(self, symbol):
        pass

    def run_forever(self, **_):
        self.on_open(self)
        self.on_message(self, json.dumps({"trade": trade()}))
        self.closed.wait()
        self.on_close(self, 1000, "closed")

    def close(self):
        self.closed.set()


class Dropped(Live):
    """One trade, one disconnect, then every later attempt fails."""

    used = False

    def run_forever(self, **_):
        if Dropped.used:
            raise ConnectionError("down")
        Dropped.used = True
        self.close()
        super().run_forever()


def test_completed_when_healthy(tmp_path):
    report = c.collect(tmp_path / "out", 0.5, [S], Live)
    st = report["symbols"][S]
    assert report["status"] == "completed", report
    assert st["connected_at_end"] and st["connected_ratio"] > 0.9
    assert st["reconnects"] == 0


def test_no_false_completed_after_drop(tmp_path):
    Dropped.used = False
    report = c.collect(tmp_path / "out", 1.5, [S], Dropped)
    assert report["status"] == "incomplete"
    assert f"{S}:not_connected_at_end" in report["failures"]
    assert report["symbols"][S]["downtime_seconds"] > 1


def test_long_silence_at_end_is_an_issue(tmp_path, monkeypatch):
    monkeypatch.setattr(c, "GAP_SECONDS", 0.3)
    report = c.collect(tmp_path / "out", 1.0, [S], Live)
    assert report["status"] == "completed_with_issues"
    assert report["symbols"][S]["receive_gaps"][-1]["position"] == "end"


def test_conflict_keeps_every_version(tmp_path):
    st, rows, out = feed(tmp_path, trade(), trade(price="11"), trade(), trade(price="11"))
    assert [r["price"] for r in rows] == ["10", "11", "10", "11"]
    assert (st["sequence_conflicts"], st["duplicate_trades"]) == (1, 0)
    record = json.loads((out / "conflicts.jsonl").read_text())
    assert record["earlier"][0][0] == "10" and record["new"][0] == "11"


def replay(tmp_path, *connections):
    """Feed one list of trades per connection number."""
    store = c.Store(tmp_path / "out", [S])
    for number, items in enumerate(connections, 1):
        for item in items:
            store.message(S, json.dumps({"trade": item}), number)
    stats = store.stats[S]
    store.close()
    with open(tmp_path / "out" / "trades.csv") as handle:
        return stats, list(csv.DictReader(handle))


def test_identical_trades_in_one_connection_are_all_kept(tmp_path):
    st, rows, out = feed(tmp_path, trade(), trade(), trade())
    assert len(rows) == 3
    assert (st["duplicate_trades"], st["shared_sequence_trades"]) == (0, 2)
    assert st["sequence_conflicts"] == 0
    assert (out / "conflicts.jsonl").read_text() == ""


def test_reconnect_dedup_counts_occurrences(tmp_path):
    # 2 on the first connection; 3 replayed on the second (1 is new);
    # 3 on the third are all replays; a 4th there is new.
    st, rows = replay(tmp_path, [trade()] * 2, [trade()] * 3, [trade()] * 4)
    assert [r["connection_no"] for r in rows] == ["1", "1", "2", "3"]
    assert st["duplicate_trades"] == 5


def test_same_number_written_differently_is_replay_duplicate(tmp_path):
    st, rows = replay(tmp_path, [trade()], [trade("1", price="10.0", amount=2)])
    assert len(rows) == 1
    assert (st["duplicate_trades"], st["sequence_conflicts"]) == (1, 0)


def test_new_version_after_reconnect_is_kept_and_logged(tmp_path):
    st, rows = replay(tmp_path, [trade()], [trade(), trade(amount="3")])
    assert [r["amount"] for r in rows] == ["2", "3"]
    assert (st["duplicate_trades"], st["sequence_conflicts"]) == (1, 1)


def test_shared_sequence_alone_stays_completed(tmp_path):
    class Shared(Live):
        def run_forever(self, **_):
            self.on_open(self)
            for item in (trade(), trade(price="11"), trade(amount="3"), trade()):
                self.on_message(self, json.dumps({"trade": item}))
            self.closed.wait()

    report = c.collect(tmp_path / "out", 0.5, [S], Shared)
    assert report["status"] == "completed" and report["issues"] == []
    assert report["totals"]["sequence_conflicts"] == 2
    assert report["totals"]["shared_sequence_trades"] == 3
    assert report["totals"]["trades_written"] == 4


def test_flagged_rows_remain_available_for_volume(tmp_path):
    _, rows, _ = feed(tmp_path, trade(amount="1"), trade(amount="4"), trade(amount="4"))
    assert [r["sequence_conflict"] for r in rows] == ["0", "1", "0"]
    assert sum(float(r["amount"]) for r in rows) == 9


def test_rollback_keeps_high_water_mark(tmp_path):
    st, rows, _ = feed(tmp_path, trade(10), trade(5), trade(11))
    assert len(rows) == 3
    assert (st["sequence_not_increasing"], st["sequence_jumps"]) == (1, 0)


def test_invalid_fields_are_rejected_and_preserved(tmp_path):
    bad = [trade(side_name=123), trade(side_name=" "), trade("abc"), trade(-5),
           trade(2.5), trade(True), trade(price=True), trade(amount=[1]),
           trade(price="nan")]
    st, rows, out = feed(tmp_path, *bad)
    assert rows == [] and st["rejected_trades"] == len(bad)
    assert len((out / "rejected.jsonl").read_text().splitlines()) == len(bad)
    assert len((out / "raw.jsonl").read_text().splitlines()) == len(bad)


def test_huge_number_does_not_drop_rest_of_list(tmp_path):
    st, rows, _ = feed(tmp_path, [trade(1, price=10**400),
                                  trade(2, updated=10**400), trade(3)])
    assert [r["sequence"] for r in rows] == ["2", "3"]
    assert rows[0]["trade_time_utc"] == "" and st["rejected_trades"] == 1


class BadSend(Live):
    def send(self, symbol):
        raise OSError("send failed")

    def run_forever(self, **_):
        self.on_open(self)
        assert self.closed.wait(2), "socket left open without a subscription"


def test_failed_subscribe_is_not_connected_and_retries(tmp_path):
    report = c.collect(tmp_path / "out", 1.5, [S], BadSend)
    st = report["symbols"][S]
    assert st["subscribe_failures"] >= 2 and st["connections_opened"] == 0
    assert st["connected_seconds"] == 0 and report["status"] == "incomplete"


def test_stuck_thread_cannot_hit_closed_files(tmp_path, monkeypatch):
    monkeypatch.setattr(c, "JOIN_TIMEOUT", 0.5)
    release, done, raised = threading.Event(), threading.Event(), []

    class Stuck(Live):
        def run_forever(self, **_):
            self.on_open(self)
            release.wait(10)
            try:
                self.on_message(self, json.dumps({"trade": trade()}))
                self.on_error(self, OSError("late"))
            except Exception as exc:
                raised.append(exc)
            done.set()

        def close(self):
            pass

    out = tmp_path / "out"
    report = c.collect(out, 0.5, [S], Stuck)
    before = (out / "report.json").read_text()
    release.set()
    assert done.wait(5) and raised == []
    st = report["symbols"][S]
    assert report["stuck_threads"] == [S] and report["status"] == "incomplete"
    assert st["connected_seconds"] > 0.3 and st["connected_at_end"]
    time.sleep(0.1)
    assert (out / "report.json").read_text() == before
    assert (out / "raw.jsonl").read_text() == ""
