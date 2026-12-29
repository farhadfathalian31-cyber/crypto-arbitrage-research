#!/usr/bin/env python3
"""
Tabdeal Futures public Broadcast trade collector (30 minutes).

READ ONLY. Public, unauthenticated Broadcast WebSocket only. No API key, no
orders, no account access, no transfers. No candles are built here.

Message envelope: the root JSON object carries "trade" and/or "order". Whether
"trade" is one object or a list has not been confirmed, so both are accepted.
Anything that does not validate goes to rejected.jsonl, never to trades.csv.

Several trades may share one sequence, so nothing is dropped within a
connection. Duplicates are removed only after a reconnect, by occurrence count.
"""

from __future__ import annotations

import copy
import csv
import json
import math
import os
import re
import signal
import sys
import threading
import time
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any

WS_URL = "wss://api1.tabdeal.org/special_margin/broadcast/"
SYMBOLS = ["BTC_USDT", "ETH_USDT", "XRP_USDT"]
REQUIRED = ("price", "amount", "updated", "sequence", "side_name", "symbol")
CSV_FIELDS = ["symbol", "sequence", "trade_time_utc", "updated_raw", "price",
              "amount", "side_name", "received_utc", "connection_no",
              "sequence_conflict"]
GAP_SECONDS = 30       # silence longer than this is listed for review
IDLE_RECONNECT = 180   # silence longer than this forces a reconnect
MAX_BACKOFF = 30
JOIN_TIMEOUT = 30      # wait for workers to stop before reporting


def utc_iso(epoch: float | None = None) -> str:
    moment = time.time() if epoch is None else epoch
    return datetime.fromtimestamp(moment, timezone.utc).isoformat()


def to_utc(value: Any) -> str:
    """Epoch (s, ms, us) or ISO-8601 with offset -> UTC. "" if not certain."""
    try:
        number = float(value)
    except OverflowError:
        return ""
    except (TypeError, ValueError):
        try:
            parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        except ValueError:
            return ""
        if parsed.tzinfo is None:  # unknown zone: do not guess
            return ""
        return parsed.astimezone(timezone.utc).isoformat()
    for scale in (1, 1e3, 1e6):
        seconds = number / scale
        if 1_500_000_000 <= seconds <= 4_000_000_000:
            return utc_iso(seconds)
    return ""


def validate_trade(item: Any, root: dict, symbol: str) -> tuple[dict | None, str]:
    if not isinstance(item, dict):
        return None, "trade_not_object"
    trade = dict(item)
    trade.setdefault("symbol", root.get("symbol"))
    missing = [k for k in REQUIRED if trade.get(k) in (None, "")]
    if missing:
        return None, "missing:" + ",".join(missing)
    if str(trade["symbol"]).upper() != symbol:
        return None, "symbol_mismatch"
    numbers = []
    for key in ("price", "amount"):
        if isinstance(trade[key], bool) or not isinstance(trade[key], (int, float, str)):
            return None, "non_numeric"
        try:
            numbers.append(float(trade[key]))
        except (ValueError, OverflowError):
            return None, "non_numeric"
    if not all(math.isfinite(n) and n > 0 for n in numbers):
        return None, "non_positive"
    # Allowed side values are not confirmed, so only the type is checked.
    if not isinstance(trade["side_name"], str) or not trade["side_name"].strip():
        return None, "invalid_side_name"
    sequence = trade["sequence"]
    if isinstance(sequence, str) and re.fullmatch(r"[0-9]{1,30}", sequence):
        sequence = int(sequence)
    if type(sequence) is not int or sequence < 0:
        return None, "invalid_sequence"
    trade["sequence"] = sequence
    return trade, ""


class Store:
    """Thread-safe output files plus per-symbol statistics."""

    def __init__(self, out_dir: Path, symbols: list[str]) -> None:
        out_dir.mkdir(parents=True, exist_ok=False)  # never overwrite a run
        self.out_dir = out_dir
        self.lock = threading.RLock()
        self.closed = False
        self.window_end: float | None = None
        self.started_mono = time.monotonic()
        self.opened_at: dict[str, float] = {}
        self.last_activity: dict[str, float] = {}
        self.files = {n: open(out_dir / f"{n}.jsonl", "w", encoding="utf-8")
                      for n in ("raw", "orders", "rejected", "events", "conflicts")}
        self.files["trades"] = open(out_dir / "trades.csv", "w", newline="",
                                    encoding="utf-8")
        self.csv = csv.DictWriter(self.files["trades"], CSV_FIELDS)
        self.csv.writeheader()
        self.stats = {s: {
            "connections_opened": 0, "connect_attempts": 0, "currently_connected": False,
            "connected_seconds": 0.0, "messages": 0, "non_json_messages": 0,
            "trades_written": 0, "order_messages": 0, "other_messages": 0,
            "rejected_trades": 0, "duplicate_trades": 0, "sequence_conflicts": 0,
            "shared_sequence_trades": 0,
            "sequence_not_increasing": 0, "sequence_jumps": 0,
            "trades_without_utc_time": 0, "errors": 0, "error_samples": [],
            "idle_reconnects": 0, "disconnects": [], "receive_gaps": [],
            "subscribe_failures": 0, "shutdown_errors": 0,
        } for s in symbols}
        self.seen: dict[str, dict[int, set]] = {s: {} for s in symbols}
        self.occurrences: dict[tuple, list[int]] = {}
        self.last_seq: dict[str, int] = {}
        self.last_rx: dict[str, tuple[float, float, int]] = {}

    def _line(self, name: str, record: dict) -> None:
        self.files[name].write(json.dumps(record, ensure_ascii=False, default=str) + "\n")
        self.files[name].flush()

    def event(self, symbol: str, event: str, **fields: Any) -> None:
        with self.lock:
            record = {"time_utc": utc_iso(), "symbol": symbol, "event": event, **fields}
            if not self.closed:
                self._line("events", record)
            print(json.dumps(record, ensure_ascii=False, default=str), flush=True)

    def error(self, symbol: str, text: str) -> None:
        with self.lock:
            if not self.closed:
                st = self.stats[symbol]
                st["errors"] += 1
                if len(st["error_samples"]) < 10:
                    st["error_samples"].append(text)
            self.event(symbol, "error", error=text)

    def count(self, symbol: str, key: str) -> None:
        with self.lock:
            self.stats[symbol][key] += 1

    def attempt(self, symbol: str) -> int:
        with self.lock:
            self.stats[symbol]["connect_attempts"] += 1
            return self.stats[symbol]["connect_attempts"]

    def opened(self, symbol: str) -> None:
        with self.lock:
            now = time.monotonic()
            self.opened_at[symbol] = self.last_activity[symbol] = now
            self.stats[symbol]["connections_opened"] += 1
            self.stats[symbol]["currently_connected"] = True

    def disconnected(self, symbol: str, stopping: bool, info: dict) -> float:
        """Close the books on a connection; returns how long it lived."""
        with self.lock:
            opened = self.opened_at.pop(symbol, None)
            if opened is None or self.closed:
                return 0.0
            end = time.monotonic()
            if self.window_end is not None:
                end = min(end, self.window_end)
            lived = max(end - opened, 0.0)
            st = self.stats[symbol]
            st["connected_seconds"] = round(st["connected_seconds"] + lived, 3)
            st["currently_connected"] = False
            if not stopping:
                st["disconnects"].append({"time_utc": utc_iso(), **info})
                self.event(symbol, "disconnected", **info)
            return lived

    def message(self, symbol: str, raw: str, conn: int) -> None:
        with self.lock:
            if self.closed:  # the report is already final
                self.event(symbol, "late_message_dropped", connection_no=conn)
                return
            now, mono = time.time(), time.monotonic()
            st = self.stats[symbol]
            st["messages"] += 1
            base = {"received_utc": utc_iso(now), "symbol": symbol, "connection_no": conn}
            self._line("raw", {**base, "raw": raw})
            previous = self.last_rx.get(symbol)
            if previous is None and mono - self.started_mono > GAP_SECONDS:
                st["receive_gaps"].append({
                    "from_utc": utc_iso(now - (mono - self.started_mono)),
                    "to_utc": utc_iso(now),
                    "seconds": round(mono - self.started_mono, 3),
                    "position": "start", "data_loss": "unverified"})
            if previous and mono - previous[1] > GAP_SECONDS:
                st["receive_gaps"].append({
                    "from_utc": utc_iso(previous[0]), "to_utc": utc_iso(now),
                    "seconds": round(mono - previous[1], 3),
                    "reconnected_in_between": previous[2] != conn,
                    "data_loss": "unverified"})
            self.last_rx[symbol] = (now, mono, conn)
            try:
                data = json.loads(raw)
            except ValueError:
                st["non_json_messages"] += 1
                return
            if not isinstance(data, dict) or not ({"trade", "order"} & data.keys()):
                st["other_messages"] += 1
                return
            if data.get("order") is not None:
                st["order_messages"] += 1
                self._line("orders", {**base, "order": data["order"]})
            if data.get("trade") is None:
                return
            items = data["trade"] if isinstance(data["trade"], list) else [data["trade"]]
            for item in items:
                try:
                    self._trade(symbol, item, data, base)
                except Exception as exc:  # one bad item must not drop the rest
                    st["rejected_trades"] += 1
                    self._line("rejected", {**base, "reason": "processing_error",
                                            "item": item})
                    self.error(symbol, "trade: " + repr(exc))

    def _trade(self, symbol: str, item: Any, root: dict, base: dict) -> None:
        st = self.stats[symbol]
        trade, reason = validate_trade(item, root, symbol)
        if trade is None:
            st["rejected_trades"] += 1
            self._line("rejected", {**base, "reason": reason, "item": item})
            return
        seq = trade["sequence"]
        content = (Decimal(str(trade["price"])), Decimal(str(trade["amount"])),
                   str(trade["updated"]), trade["side_name"])
        known = self.seen[symbol].get(seq, set())
        # [rows written, connection, seen on it, rows written before it]
        count = self.occurrences.setdefault((symbol, seq, content), [0, 0, 0, 0])
        if count[1] != base["connection_no"]:
            count[1:] = [base["connection_no"], 0, count[0]]
        count[2] += 1
        if count[2] <= count[3]:  # replay of a row from an earlier connection
            st["duplicate_trades"] += 1
            return
        conflict = bool(known) and content not in known
        if conflict:  # same sequence, different content: log it, keep the row
            st["sequence_conflicts"] += 1
            self._line("conflicts", {
                **base, "sequence": seq,
                "earlier": [[str(v) for v in old] for old in known],
                "new": [str(v) for v in content]})
        last = self.last_seq.get(symbol)
        if last is not None and seq <= last:
            st["sequence_not_increasing"] += 1
        elif last is not None and seq > last + 1:
            st["sequence_jumps"] += 1
        self.last_seq[symbol] = seq if last is None else max(seq, last)
        when = to_utc(trade["updated"])
        if not when:
            st["trades_without_utc_time"] += 1
        self.csv.writerow({
            "symbol": symbol, "sequence": seq, "trade_time_utc": when,
            "updated_raw": trade["updated"], "price": trade["price"],
            "amount": trade["amount"], "side_name": trade["side_name"],
            "received_utc": base["received_utc"],
            "connection_no": base["connection_no"],
            "sequence_conflict": int(conflict)})
        self.files["trades"].flush()
        if known:
            st["shared_sequence_trades"] += 1
        self.seen[symbol].setdefault(seq, set()).add(content)
        count[0] += 1
        st["trades_written"] += 1

    def close(self) -> None:
        with self.lock:
            self.closed = True
            for handle in self.files.values():
                handle.close()


def default_app_factory(url: str, **callbacks: Any) -> Any:
    import websocket  # imported lazily so tests run without the dependency
    websocket.setdefaulttimeout(20)
    return websocket.WebSocketApp(
        url, header=["User-Agent: Tabdeal-Futures-Broadcast-Collector/1.0"], **callbacks)


class SymbolWorker(threading.Thread):
    def __init__(self, symbol: str, store: Store, stop: threading.Event, factory: Any):
        super().__init__(name=symbol, daemon=True)
        self.symbol, self.store, self.stop_flag, self.factory = symbol, store, stop, factory
        self.app: Any = None

    def run(self) -> None:
        backoff = 1
        while not self.stop_flag.is_set():
            attempt = self.store.attempt(self.symbol)
            close_info: dict[str, Any] = {}

            def on_open(ws: Any, attempt: int = attempt) -> None:
                try:
                    ws.send(self.symbol)  # plain text, per official docs
                except Exception as exc:
                    self.store.count(self.symbol, "subscribe_failures")
                    self.store.error(self.symbol, "subscribe: " + repr(exc))
                    ws.close()  # not subscribed: retry on a new connection
                    return
                self.store.opened(self.symbol)
                self.store.event(self.symbol, "subscribed", connection_no=attempt)

            def on_message(ws: Any, raw: Any, attempt: int = attempt) -> None:
                self.store.last_activity[self.symbol] = time.monotonic()
                if isinstance(raw, bytes):
                    raw = raw.decode("utf-8", "replace")
                try:
                    self.store.message(self.symbol, raw, attempt)
                except Exception as exc:
                    self.store.error(self.symbol, "processing: " + repr(exc))

            def on_error(ws: Any, error: Any) -> None:
                if self.stop_flag.is_set():  # noise from our own close
                    self.store.count(self.symbol, "shutdown_errors")
                    self.store.event(self.symbol, "shutdown_error", error=repr(error))
                else:
                    self.store.error(self.symbol, repr(error))

            def on_close(ws: Any, status: Any, message: Any, info: dict = close_info) -> None:
                info.update(status=status, message=message)

            try:
                self.app = self.factory(WS_URL, on_open=on_open, on_message=on_message,
                                        on_error=on_error, on_close=on_close)
                self.app.run_forever(ping_interval=20, ping_timeout=8)
            except Exception as exc:
                self.store.error(self.symbol, repr(exc))

            lived = self.store.disconnected(
                self.symbol, self.stop_flag.is_set(), close_info)
            if lived > 60:
                backoff = 1
            if self.stop_flag.wait(backoff):
                break
            backoff = min(backoff * 2, MAX_BACKOFF)

    def close_socket(self) -> None:
        if self.app is not None:
            try:
                self.app.close()
            except Exception as exc:
                self.store.error(self.symbol, "close: " + repr(exc))


def collect(out_dir: Path, duration: float, symbols: list[str] = SYMBOLS,
            factory: Any = default_app_factory,
            stop: threading.Event | None = None) -> dict:
    stop = stop or threading.Event()
    store = Store(out_dir, symbols)
    started, started_mono = utc_iso(), time.monotonic()
    workers = [SymbolWorker(s, store, stop, factory) for s in symbols]
    for w in workers:
        w.start()
    while not stop.is_set() and time.monotonic() - started_mono < duration:
        stop.wait(min(1.0, max(0.0, duration - (time.monotonic() - started_mono))))
        for w in workers:
            now = time.monotonic()
            with store.lock:
                idle = (w.symbol in store.opened_at
                        and now - store.last_activity[w.symbol] > IDLE_RECONNECT)
                if idle:
                    store.stats[w.symbol]["idle_reconnects"] += 1
                    store.last_activity[w.symbol] = now
            if idle:
                w.close_socket()
    interrupted = stop.is_set()
    with store.lock:
        end_mono = store.window_end = time.monotonic()
        connected_at_end = set(store.opened_at)
    actual = end_mono - started_mono
    stop.set()
    join_by = time.monotonic() + JOIN_TIMEOUT
    while any(w.is_alive() for w in workers) and time.monotonic() < join_by:
        for w in workers:
            if w.is_alive():
                w.close_socket()
                w.join(0.5)
    stuck = [w.symbol for w in workers if w.is_alive()]

    with store.lock:  # nothing can change the statistics until files are closed
        report = build_report(store, started, duration, actual, end_mono,
                              connected_at_end, interrupted, stuck)
        (out_dir / "report.json").write_text(
            json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
        store.close()
    return report


def build_report(store: Store, started: str, duration: float, actual: float,
                 end_mono: float, connected_at_end: set, interrupted: bool,
                 stuck: list[str]) -> dict:
    """Call with store.lock held."""
    stats = copy.deepcopy(store.stats)
    failures = (["interrupted"] if interrupted else []) + [
        f"{s}:stuck_thread" for s in stuck]
    issues = []
    for symbol, st in stats.items():
        opened = store.opened_at.get(symbol)  # only a stuck worker still has one
        if opened is not None:
            st["connected_seconds"] = round(
                st["connected_seconds"] + max(end_mono - opened, 0.0), 3)
        st["connected_at_end"] = symbol in connected_at_end
        st["reconnects"] = max(st["connections_opened"] - 1, 0)
        st["downtime_seconds"] = round(max(actual - st["connected_seconds"], 0.0), 3)
        st["connected_ratio"] = (
            round(min(st["connected_seconds"] / actual, 1), 4) if actual else 0)
        last = store.last_rx.get(symbol)
        silent = max(end_mono - last[1], 0.0) if last else None
        st["seconds_silent_at_end"] = None if silent is None else round(silent, 3)
        if silent is not None and silent > GAP_SECONDS:
            st["receive_gaps"].append({
                "from_utc": utc_iso(last[0]), "to_utc": utc_iso(last[0] + silent),
                "seconds": round(silent, 3), "position": "end",
                "data_loss": "unverified"})
        if not st["trades_written"]:
            failures.append(f"{symbol}:no_trades")
        if not st["connected_at_end"]:
            failures.append(f"{symbol}:not_connected_at_end")
        for key in ("disconnects", "receive_gaps", "subscribe_failures", "errors",
                    "rejected_trades"):
            if st[key]:
                issues.append(f"{symbol}:{key}")
    status = ("incomplete" if failures
              else "completed_with_issues" if issues else "completed")
    return {
        "mode": "READ_ONLY", "api_key_used": False, "trading_enabled": False,
        "candles_built": False, "endpoint": WS_URL,
        "started_utc": started, "finished_utc": utc_iso(),
        "planned_seconds": duration, "actual_seconds": round(actual, 3),
        "interrupted": interrupted, "stuck_threads": stuck,
        "status": status, "failures": failures, "issues": issues,
        "note": "no status proves that the data has no gaps or losses",
        "totals": {k: sum(st[k] for st in stats.values()) for k in (
            "messages", "trades_written", "order_messages", "rejected_trades",
            "duplicate_trades", "sequence_conflicts", "shared_sequence_trades",
            "errors")},
        "symbols": stats,
    }


def main() -> int:
    duration = int(os.getenv("WS_SECONDS", "1800"))
    if not 30 <= duration <= 1800:
        print("WS_SECONDS must be between 30 and 1800")
        return 2
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    out_dir = Path(os.getenv("OUTPUT_DIR", f"collector_output/{stamp}"))
    stop = threading.Event()
    signal.signal(signal.SIGINT, lambda *_: stop.set())
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    report = collect(out_dir, duration, stop=stop)
    print(json.dumps(report, ensure_ascii=False, indent=2))
    return 0 if report["status"] == "completed" else 1


if __name__ == "__main__":
    sys.exit(main())
