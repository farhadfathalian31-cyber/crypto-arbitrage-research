"""Offline tests with a scripted fake server. They never contact Tabdeal."""
import csv
import json
import os
import queue
import threading
import time
from pathlib import Path

import pytest

import tabdeal_futures_candle_builder as candles
import tabdeal_futures_trade_collector_overlap as c

S = "BTC_USDT"


def trade(seq=1, **extra):
    item = {"price": "10", "amount": "2", "updated": "2026-12-29 10:00:00.000001+00:00",
            "sequence": seq, "side_name": "Buy", "symbol": S, **extra}
    return json.dumps({"trade": item})


def wait_for(condition, seconds=4.0):
    end = time.monotonic() + seconds
    while not condition():
        assert time.monotonic() < end, "condition not reached"
        time.sleep(0.01)


class Server:
    """Creates one fake connection per attempt; the test drives each of them."""

    def __init__(self, refuse=()):
        self.apps, self.refuse, self.log = [], set(refuse), []

    def __call__(self, url, **callbacks):
        app = App(self, len(self.apps) + 1, callbacks)
        self.apps.append(app)
        return app

    def app(self, number):
        wait_for(lambda: len(self.apps) >= number)
        wait_for(lambda: self.apps[number - 1].subscribed.is_set())
        return self.apps[number - 1]


class App:
    def __init__(self, server, number, callbacks):
        self.server, self.number, self.cb = server, number, callbacks
        self.inbox, self.subscribed = queue.Queue(), threading.Event()
        self.open, self.sent = False, []

    def send(self, text):
        self.sent.append(text)

    def run_forever(self, **_):
        if self.number in self.server.refuse or "rest" in self.server.refuse and self.number > 1:
            raise ConnectionError("refused")
        self.open = True
        self.server.log.append(("open", self.number))
        self.cb["on_open"](self)
        self.subscribed.set()
        while True:
            kind, value = self.inbox.get()
            if kind == "close":
                self.open = False
                self.server.log.append(("close", self.number))
                self.cb["on_close"](self, 1000, value)
                return
            self.cb["on_message"](self, value)
            self.inbox.task_done()

    def deliver(self, *messages):
        for message in messages:
            self.inbox.put(("msg", message))
        wait_for(lambda: self.inbox.unfinished_tasks == 0)

    def drop(self):
        self.inbox.put(("close", "please reconnect"))

    def close(self):
        if self.open:
            self.inbox.put(("close", "by client"))


@pytest.fixture(autouse=True)
def fast(monkeypatch):
    for name, value in (("ROTATE_AFTER", 0.3), ("OVERLAP_SECONDS", 0.4),
                        ("HANDOVER_TIMEOUT", 1.2), ("ROTATE_RETRY", 0.3),
                        ("TICK", 0.02)):
        monkeypatch.setattr(c, name, value)


class Run:
    def __init__(self, tmp_path, server, duration=3.0):
        self.out, self.result = tmp_path / "out", {}
        self.thread = threading.Thread(target=lambda: self.result.update(
            c.collect(self.out, duration, [S], server)))
        self.thread.start()

    def finish(self):
        self.thread.join(20)
        assert self.result, "collector did not finish"
        with open(self.out / "trades.csv") as handle:
            rows = list(csv.DictReader(handle))
        return self.result, self.result["symbols"][S], rows


def stop_rotating(monkeypatch):
    monkeypatch.setattr(c, "ROTATE_AFTER", 999)


def test_second_connection_opens_and_overlaps_before_first_closes(tmp_path, monkeypatch):
    server = Server()
    run = Run(tmp_path, server)
    first = server.app(1)
    first.deliver(trade(1))
    second = server.app(2)
    stop_rotating(monkeypatch)
    assert first.open and second.open
    first.deliver(trade(2))
    second.deliver(trade(2))
    started = time.monotonic()
    wait_for(lambda: not first.open)
    assert time.monotonic() - started >= 0.3, "no real overlap"
    second.deliver(trade(3))
    report, st, rows = run.finish()
    assert server.log.index(("open", 2)) < server.log.index(("close", 1))
    assert [r["sequence"] for r in rows] == ["1", "2", "3"]
    assert st["duplicate_trades"] == 1 and st["disconnects"] == []
    (handover,) = st["handovers"]
    assert handover["proven"] and handover["common_trades"] == 1
    assert report["status"] == "completed", report
    assert first.sent == second.sent == [S]


def test_first_is_not_closed_without_a_common_trade(tmp_path, monkeypatch):
    server = Server()
    run = Run(tmp_path, server)
    first = server.app(1)
    first.deliver(trade(1))
    second = server.app(2)
    stop_rotating(monkeypatch)
    second.deliver(trade(50))
    time.sleep(0.7)                      # longer than the minimum overlap
    assert first.open
    first.deliver(trade(50))
    wait_for(lambda: not first.open)
    assert run.finish()[1]["handovers"][0]["proven"]


def test_shared_trades_written_once_and_different_ones_kept(tmp_path, monkeypatch):
    server = Server()
    run = Run(tmp_path, server)
    first = server.app(1)
    second = server.app(2)
    stop_rotating(monkeypatch)
    batch = [trade(7), trade(7), trade(7, price="11"), trade(7, amount="3")]
    order = json.dumps({"order": {"sequence": 9, "price": "1"}})
    first.deliver(*batch, order)
    second.deliver(*batch, order)
    _, st, rows = run.finish()
    assert [(r["price"], r["amount"]) for r in rows] == [
        ("10", "2"), ("10", "2"), ("11", "2"), ("10", "3")]
    assert st["duplicate_trades"] == 4
    assert (st["order_messages"], st["duplicate_orders"]) == (1, 1)


def test_refused_second_connection_keeps_the_first(tmp_path):
    server = Server(refuse={"rest"})
    run = Run(tmp_path, server)
    first = server.app(1)
    first.deliver(trade(1))
    wait_for(lambda: len(server.apps) >= 3)          # it retries
    assert first.open
    first.deliver(trade(2))
    report, st, rows = run.finish()
    assert len(rows) == 2 and st["standby_failures"] >= 2
    assert st["disconnects"] == [] and st["handovers"] == []
    assert report["status"] == "completed", report


def test_silent_second_connection_is_abandoned(tmp_path, monkeypatch):
    server = Server()
    run = Run(tmp_path, server)
    first = server.app(1)
    second = server.app(2)
    stop_rotating(monkeypatch)
    deadline = time.monotonic() + 1.8
    number = 0
    while time.monotonic() < deadline:
        number += 1
        first.deliver(trade(number))
        time.sleep(0.1)
    assert first.open and not second.open
    _, st, rows = run.finish()
    assert len(rows) == number and st["standby_failures"] == 1


def test_drop_without_second_connection_reconnects_and_is_reported(tmp_path, monkeypatch):
    stop_rotating(monkeypatch)
    server = Server()
    run = Run(tmp_path, server)
    first = server.app(1)
    first.deliver(trade(1))
    first.drop()
    second = server.app(2)
    second.deliver(trade(1), trade(2))
    report, st, rows = run.finish()
    assert [r["sequence"] for r in rows] == ["1", "2"]
    assert len(st["disconnects"]) == 1
    assert report["status"] == "completed_with_issues"
    cover = candles.load_coverage(run.out)[S]
    assert len(cover["live"]) == 2


def test_drop_during_overlap_after_common_trade_is_seamless(tmp_path, monkeypatch):
    monkeypatch.setattr(c, "OVERLAP_SECONDS", 30)
    server = Server()
    run = Run(tmp_path, server)
    first = server.app(1)
    second = server.app(2)
    stop_rotating(monkeypatch)
    first.deliver(trade(1))
    second.deliver(trade(1))
    first.drop()
    wait_for(lambda: not first.open)
    second.deliver(trade(2))
    report, st, rows = run.finish()
    assert len(rows) == 2 and st["disconnects"] == [] and st["receive_gaps"] == []
    assert report["status"] == "completed", report


def test_drop_during_overlap_before_common_trade_is_flagged(tmp_path, monkeypatch):
    server = Server()
    run = Run(tmp_path, server)
    first = server.app(1)
    first.deliver(trade(1))
    second = server.app(2)
    stop_rotating(monkeypatch)
    first.drop()
    wait_for(lambda: not first.open)
    second.deliver(trade(2))
    report, st, _ = run.finish()
    assert st["handovers"][0]["proven"] is False
    assert st["receive_gaps"][0]["reason"] == "unproven_handover"
    assert report["status"] == "completed_with_issues"


def test_trade_from_an_old_connection_does_not_prove_overlap(tmp_path, monkeypatch):
    server = Server()
    run = Run(tmp_path, server, duration=4.0)
    first = server.app(1)
    first.deliver(trade(100))            # only connection 1 ever gets this from 1/2
    second = server.app(2)
    stop_rotating(monkeypatch)
    first.deliver(trade(1))
    second.deliver(trade(1))
    wait_for(lambda: not first.open)     # 1 -> 2 is a real, proven handover
    monkeypatch.setattr(c, "ROTATE_AFTER", 0.3)
    third = server.app(3)
    stop_rotating(monkeypatch)
    third.deliver(trade(100))            # repeats connection 1; 2 never had it
    time.sleep(0.7)                      # longer than the minimum overlap
    assert second.open, "current connection closed without proof"
    second.drop()
    wait_for(lambda: not second.open)
    third.deliver(trade(2))
    report, st, rows = run.finish()
    assert [h["proven"] for h in st["handovers"]] == [True, False]
    assert st["handovers"][1]["common_trades"] == 0
    assert st["receive_gaps"][0]["reason"] == "unproven_handover"
    assert report["status"] == "completed_with_issues"
    assert sorted(r["sequence"] for r in rows) == ["1", "100", "2"]


DATA = os.getenv("OVERLAP_DATA_DIR")


@pytest.mark.skipif(not DATA, reason="OVERLAP_DATA_DIR is not set")
def test_real_data_seen_by_two_connections_is_written_once(tmp_path):
    """Recorded messages, each delivered again by a second, lagging connection."""
    with open(Path(DATA) / "raw.jsonl") as handle:
        raw = [json.loads(line) for line in handle]
    col = c.Collector(tmp_path / "out", c.SYMBOLS, None)
    for i, record in enumerate(raw):
        col.message(record["symbol"], record["raw"], 1)
        if i >= 25:
            col.message(raw[i - 25]["symbol"], raw[i - 25]["raw"], 2)
    for record in raw[-25:]:
        col.message(record["symbol"], record["raw"], 2)

    def rows(path):
        with open(path) as handle:
            return sorted((r["symbol"], r["sequence"], r["price"], r["amount"],
                           r["updated_raw"], r["side_name"]) for r in csv.DictReader(handle))

    col.files["trades"].flush()
    assert rows(tmp_path / "out" / "trades.csv") == rows(Path(DATA) / "trades.csv")
