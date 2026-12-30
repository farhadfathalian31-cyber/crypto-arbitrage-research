#!/usr/bin/env python3
"""
Tabdeal Futures public Broadcast trade collector with overlapping rotation.

READ ONLY. Public, unauthenticated Broadcast WebSocket only. No API key, no
orders, no account access, no transfers.

The server closes a connection after roughly an hour. Before that, a second
connection is opened for the symbol; the old one is closed only after both have
delivered the same trade and OVERLAP_SECONDS have passed. If the second one
fails, the first is kept and the rotation is retried.

Duplicates between connections are removed by occurrence count: a trade is
written as many times as the connection that saw it most often delivered it.
So nothing is dropped within one connection, and different trades sharing a
sequence are all kept.

events.jsonl uses "subscribed"/"disconnected" for the SYMBOL (first connection
up / last connection down), so the candle builder reads this output unchanged.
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
ROTATE_AFTER = 3000       # open the second connection at this age (50 minutes)
OVERLAP_SECONDS = 10      # minimum time both connections deliver data
HANDOVER_TIMEOUT = 60     # give up on a second connection that proves nothing
ROTATE_RETRY = 60         # wait before trying another second connection
CONNECT_TIMEOUT = 30      # a connection not subscribed by then is replaced
IDLE_ROTATE = 180         # silence longer than this asks for a second connection
GAP_SECONDS = 30          # silence longer than this is listed for review
MAX_BACKOFF = 30
JOIN_TIMEOUT = 30
TICK = 0.2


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


class Leg:
    """One WebSocket connection, running in its own thread."""

    def __init__(self, symbol: str, number: int) -> None:
        self.symbol, self.number = symbol, number
        self.app: Any = None
        self.thread: threading.Thread | None = None
        self.created = time.monotonic()
        self.opened: float | None = None      # subscribed at (monotonic)
        self.first_msg: float | None = None
        self.first_epoch: float | None = None
        self.last_msg: float | None = None
        self.last_epoch: float | None = None
        self.ended = False                    # run_forever returned
        self.retired = False                  # we asked it to close
        self.common = 0                       # trades also seen by the other leg
        self.close_info: dict[str, Any] = {}

    @property
    def live(self) -> bool:
        return self.opened is not None and not self.ended and not self.retired


class Slot:
    """Connection state of one symbol."""

    def __init__(self) -> None:
        self.primary: Leg | None = None
        self.standby: Leg | None = None
        self.legs: list[Leg] = []
        self.covered_since: float | None = None
        self.next_primary = 0.0
        self.next_standby = 0.0
        self.backoff = 1
        self.gap_from: float | None = None    # unproven handover, not yet closed


class Collector:
    def __init__(self, out_dir: Path, symbols: list[str], factory: Any) -> None:
        out_dir.mkdir(parents=True, exist_ok=False)  # never overwrite a run
        self.out_dir, self.factory = out_dir, factory
        self.lock = threading.RLock()
        self.closed = False
        self.stopping = False
        self.window_end: float | None = None
        self.started_mono = time.monotonic()
        self.files = {n: open(out_dir / f"{n}.jsonl", "w", encoding="utf-8")
                      for n in ("raw", "orders", "rejected", "events", "conflicts")}
        self.files["trades"] = open(out_dir / "trades.csv", "w", newline="",
                                    encoding="utf-8")
        self.csv = csv.DictWriter(self.files["trades"], CSV_FIELDS)
        self.csv.writeheader()
        self.slots = {s: Slot() for s in symbols}
        self.stats = {s: {
            "connect_attempts": 0, "connections_opened": 0, "connected_seconds": 0.0,
            "messages": 0, "non_json_messages": 0, "other_messages": 0,
            "trades_written": 0, "order_messages": 0, "rejected_trades": 0,
            "duplicate_trades": 0, "duplicate_orders": 0, "sequence_conflicts": 0,
            "shared_sequence_trades": 0, "trades_without_utc_time": 0,
            "errors": 0, "error_samples": [], "subscribe_failures": 0,
            "standby_failures": 0, "handovers": [], "disconnects": [],
            "receive_gaps": [],
        } for s in symbols}
        self.trade_counts: dict[tuple, list] = {}   # key -> [written, {conn: seen}]
        self.order_counts: dict[tuple, list] = {}
        self.seen: dict[tuple, set] = {}            # (symbol, sequence) -> contents
        self.last_rx: dict[str, tuple[float, float]] = {}

    # ---- logging ----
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

    # ---- data ----
    @staticmethod
    def _is_new(counts: dict, key: tuple, conn: int) -> bool:
        entry = counts.setdefault(key, [0, {}])
        entry[1][conn] = entry[1].get(conn, 0) + 1
        return entry[1][conn] > entry[0]

    def _common(self, symbol: str, key: tuple, conn: int) -> None:
        """Count a trade only when BOTH current connections have delivered it."""
        slot = self.slots[symbol]
        if slot.primary is None or slot.standby is None:
            return
        pair = {slot.primary.number, slot.standby.number}
        if conn not in pair:  # an old connection proves nothing about these two
            return
        (other,) = pair - {conn}
        seen = self.trade_counts[key][1]
        if seen[conn] <= seen.get(other, 0):  # this occurrence reached both
            slot.standby.common += 1

    def message(self, symbol: str, raw: str, conn: int) -> None:
        with self.lock:
            if self.closed:
                self.event(symbol, "late_message_dropped", connection_no=conn)
                return
            now, mono = time.time(), time.monotonic()
            st, slot = self.stats[symbol], self.slots[symbol]
            st["messages"] += 1
            base = {"received_utc": utc_iso(now), "symbol": symbol, "connection_no": conn}
            self._line("raw", {**base, "raw": raw})
            for leg in slot.legs:
                if leg.number == conn:
                    if leg.first_msg is None:
                        leg.first_msg, leg.first_epoch = mono, now
                    leg.last_msg, leg.last_epoch = mono, now
                    if slot.gap_from is not None and not leg.ended:
                        self._gap(symbol, slot.gap_from, now, "unproven_handover")
                        slot.gap_from = None
            previous = self.last_rx.get(symbol)
            start = self.started_mono
            if previous is None and mono - start > GAP_SECONDS:
                self._gap(symbol, now - (mono - start), now, "start")
            elif previous and mono - previous[1] > GAP_SECONDS:
                self._gap(symbol, previous[0], now, "silence")
            self.last_rx[symbol] = (now, mono)
            try:
                data = json.loads(raw)
            except ValueError:
                st["non_json_messages"] += 1
                return
            if not isinstance(data, dict) or not ({"trade", "order"} & data.keys()):
                st["other_messages"] += 1
                return
            if data.get("order") is not None:
                key = (symbol, json.dumps(data["order"], sort_keys=True))
                if self._is_new(self.order_counts, key, conn):
                    self.order_counts[key][0] += 1
                    st["order_messages"] += 1
                    self._line("orders", {**base, "order": data["order"]})
                else:
                    st["duplicate_orders"] += 1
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
        key = (symbol, seq, content)
        if not self._is_new(self.trade_counts, key, base["connection_no"]):
            st["duplicate_trades"] += 1
            self._common(symbol, key, base["connection_no"])
            return
        known = self.seen.get((symbol, seq), set())
        conflict = bool(known) and content not in known
        if conflict:
            st["sequence_conflicts"] += 1
            self._line("conflicts", {
                **base, "sequence": seq,
                "earlier": [[str(v) for v in old] for old in known],
                "new": [str(v) for v in content]})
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
        self.seen.setdefault((symbol, seq), set()).add(content)
        self.trade_counts[key][0] += 1
        st["trades_written"] += 1

    def _gap(self, symbol: str, start: float, end: float, reason: str) -> None:
        start, end = min(start, end), max(start, end)
        self.stats[symbol]["receive_gaps"].append({
            "from_utc": utc_iso(start), "to_utc": utc_iso(end),
            "seconds": round(end - start, 3), "reason": reason,
            "data_loss": "unverified"})

    # ---- connections ----
    def _coverage(self, symbol: str, info: dict | None = None) -> None:
        """Log when the symbol goes from no live connection to some, or back."""
        slot, st = self.slots[symbol], self.stats[symbol]
        live = any(leg.live for leg in slot.legs)
        now = time.monotonic()
        if self.window_end is not None:
            now = min(now, self.window_end)
        if live and slot.covered_since is None and not self.stopping:
            slot.covered_since = now
            self.event(symbol, "subscribed")
        elif not live and slot.covered_since is not None:
            st["connected_seconds"] = round(
                st["connected_seconds"] + max(now - slot.covered_since, 0.0), 3)
            slot.covered_since = None
            if not self.stopping:
                st["disconnects"].append({"time_utc": utc_iso(), **(info or {})})
                self.event(symbol, "disconnected", **(info or {}))

    def start_leg(self, symbol: str) -> Leg:
        """Call with the lock held."""
        self.stats[symbol]["connect_attempts"] += 1
        leg = Leg(symbol, self.stats[symbol]["connect_attempts"])
        self.slots[symbol].legs.append(leg)
        leg.thread = threading.Thread(target=self.run_leg, args=(leg,), daemon=True)
        leg.thread.start()
        return leg

    def _leg_error(self, leg: Leg, text: str) -> None:
        with self.lock:
            if self.stopping or leg.retired:
                self.event(leg.symbol, "close_error", connection_no=leg.number, error=text)
            elif leg is self.slots[leg.symbol].standby:
                # the first connection is still collecting: not a data problem
                self.event(leg.symbol, "standby_error", connection_no=leg.number,
                           error=text)
            else:
                self.error(leg.symbol, text)

    def run_leg(self, leg: Leg) -> None:
        symbol = leg.symbol

        def on_open(ws: Any) -> None:
            if leg.retired or self.stopping:
                ws.close()
                return
            try:
                ws.send(symbol)  # plain text, per official docs
            except Exception as exc:
                with self.lock:
                    self.stats[symbol]["subscribe_failures"] += 1
                self._leg_error(leg, "subscribe: " + repr(exc))
                ws.close()
                return
            with self.lock:
                leg.opened = time.monotonic()
                self.stats[symbol]["connections_opened"] += 1
                self.event(symbol, "leg_subscribed", connection_no=leg.number)
                self._coverage(symbol)

        def on_message(ws: Any, raw: Any) -> None:
            if isinstance(raw, bytes):
                raw = raw.decode("utf-8", "replace")
            try:
                self.message(symbol, raw, leg.number)
            except Exception as exc:
                self.error(symbol, "processing: " + repr(exc))

        def on_error(ws: Any, error: Any) -> None:
            self._leg_error(leg, repr(error))

        def on_close(ws: Any, status: Any, message: Any) -> None:
            leg.close_info = {"status": status, "message": message}

        try:
            leg.app = self.factory(WS_URL, on_open=on_open, on_message=on_message,
                                   on_error=on_error, on_close=on_close)
            if not leg.retired:
                leg.app.run_forever(ping_interval=20, ping_timeout=8)
        except Exception as exc:
            self._leg_error(leg, repr(exc))
        finally:
            with self.lock:
                leg.ended = True
                if not self.closed:
                    self.event(symbol, "leg_closed", connection_no=leg.number,
                               **leg.close_info)
                    self.supervise(symbol)
                    self._coverage(symbol, leg.close_info)

    def _promote(self, symbol: str, proven: bool, reason: str) -> None:
        """The second connection becomes the only one that counts."""
        slot = self.slots[symbol]
        old, new = slot.primary, slot.standby
        overlap = 0.0
        if new.first_msg is not None:
            overlap = time.monotonic() - new.first_msg
        self.stats[symbol]["handovers"].append({
            "time_utc": utc_iso(), "from_connection": old.number,
            "to_connection": new.number, "reason": reason, "proven": proven,
            "common_trades": new.common, "overlap_seconds": round(overlap, 3)})
        if not proven and old.last_epoch is not None:
            if new.first_epoch is None:
                slot.gap_from = old.last_epoch  # closed by the next message
            else:
                self._gap(symbol, old.last_epoch, new.first_epoch, "unproven_handover")
        old.retired = True
        slot.primary, slot.standby, slot.backoff = new, None, 1
        self.event(symbol, "handover", connection_no=new.number, proven=proven,
                   common_trades=new.common)

    def supervise(self, symbol: str) -> None:
        """Decide what to open or retire. Call with the lock held."""
        if self.stopping:
            return
        slot, now = self.slots[symbol], time.monotonic()
        primary, standby = slot.primary, slot.standby

        if standby is not None and (standby.ended or standby.retired):
            self.stats[symbol]["standby_failures"] += 1
            slot.standby, slot.next_standby = None, now + ROTATE_RETRY
            standby = None

        if primary is not None and (primary.ended or primary.retired):
            if standby is not None and standby.live:
                self._promote(symbol, standby.common > 0, "old_connection_closed")
                return
            if primary.opened is not None and now - primary.opened > 60:
                slot.backoff = 1
            slot.next_primary = now + slot.backoff
            slot.backoff = min(slot.backoff * 2, MAX_BACKOFF)
            if standby is not None:          # still connecting: let it take over
                slot.primary, slot.standby = standby, None
            else:
                slot.primary = None
            return

        if primary is None:
            if now >= slot.next_primary:
                slot.primary = self.start_leg(symbol)
            return

        if primary.opened is None:
            if now - primary.created > CONNECT_TIMEOUT:
                primary.retired = True
            return

        if standby is None:
            last = primary.last_msg or primary.opened
            due = now - primary.opened >= ROTATE_AFTER or now - last > IDLE_ROTATE
            if due and now >= slot.next_standby:
                slot.standby = self.start_leg(symbol)
            return

        if (standby.live and standby.common > 0 and standby.first_msg is not None
                and now - standby.first_msg >= OVERLAP_SECONDS):
            self._promote(symbol, True, "rotation")
        elif now - standby.created > HANDOVER_TIMEOUT:
            stale = (primary.last_msg or 0.0) < standby.created
            if standby.live and standby.first_msg is not None and stale:
                self._promote(symbol, False, "old_connection_silent")
            else:
                self.event(symbol, "standby_abandoned", connection_no=standby.number)
                standby.retired = True

    def close_unwanted(self) -> None:
        """Close retired connections. Never call with the lock held."""
        with self.lock:
            legs = [leg for slot in self.slots.values() for leg in slot.legs
                    if not leg.ended and (leg.retired or self.stopping)]
        for leg in legs:
            if leg.app is not None:
                try:
                    leg.app.close()
                except Exception as exc:
                    self.event(leg.symbol, "close_error", error=repr(exc))


def default_app_factory(url: str, **callbacks: Any) -> Any:
    import websocket  # imported lazily so tests run without the dependency
    websocket.setdefaulttimeout(20)
    return websocket.WebSocketApp(
        url, header=["User-Agent: Tabdeal-Futures-Broadcast-Collector/2.0"], **callbacks)


def collect(out_dir: Path, duration: float, symbols: list[str] = SYMBOLS,
            factory: Any = default_app_factory,
            stop: threading.Event | None = None) -> dict:
    stop = stop or threading.Event()
    col = Collector(out_dir, symbols, factory)
    started = utc_iso()
    while not stop.is_set() and time.monotonic() - col.started_mono < duration:
        with col.lock:
            for symbol in symbols:
                col.supervise(symbol)
        col.close_unwanted()
        stop.wait(max(0.0, min(TICK, duration - (time.monotonic() - col.started_mono))))
    interrupted = stop.is_set()
    with col.lock:
        end = col.window_end = time.monotonic()
        connected_at_end = {s for s, slot in col.slots.items()
                            if any(leg.live for leg in slot.legs)}
        col.stopping = True
        for symbol in symbols:  # close the books on coverage at the window end
            slot, st = col.slots[symbol], col.stats[symbol]
            if slot.covered_since is not None:
                st["connected_seconds"] = round(
                    st["connected_seconds"] + max(end - slot.covered_since, 0.0), 3)
                slot.covered_since = None
    actual = end - col.started_mono
    legs = [leg for slot in col.slots.values() for leg in slot.legs]
    join_by = time.monotonic() + JOIN_TIMEOUT
    while any(l.thread.is_alive() for l in legs) and time.monotonic() < join_by:
        col.close_unwanted()
        for leg in legs:
            leg.thread.join(0.1)
    stuck = sorted({l.symbol for l in legs if l.thread.is_alive()})
    with col.lock:
        report = build_report(col, started, duration, actual, end,
                              connected_at_end, interrupted, stuck)
        (out_dir / "report.json").write_text(
            json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
        col.closed = True
        for handle in col.files.values():
            handle.close()
    return report


def build_report(col: Collector, started: str, duration: float, actual: float,
                 end: float, connected_at_end: set, interrupted: bool,
                 stuck: list[str]) -> dict:
    """Call with the lock held."""
    stats = copy.deepcopy(col.stats)
    failures = (["interrupted"] if interrupted else []) + [
        f"{s}:stuck_thread" for s in stuck]
    issues = []
    for symbol, st in stats.items():
        last = col.last_rx.get(symbol)
        silent = max(end - last[1], 0.0) if last else None
        st["seconds_silent_at_end"] = None if silent is None else round(silent, 3)
        if silent is not None and (silent > GAP_SECONDS
                                   or col.slots[symbol].gap_from is not None):
            st["receive_gaps"].append({
                "from_utc": utc_iso(last[0]), "to_utc": utc_iso(last[0] + silent),
                "seconds": round(silent, 3), "reason": "end",
                "data_loss": "unverified"})
        st["connected_at_end"] = symbol in connected_at_end
        st["downtime_seconds"] = round(max(actual - st["connected_seconds"], 0.0), 3)
        st["connected_ratio"] = (
            round(min(st["connected_seconds"] / actual, 1), 4) if actual else 0)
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
        "rotate_after_seconds": ROTATE_AFTER, "overlap_seconds": OVERLAP_SECONDS,
        "interrupted": interrupted, "stuck_threads": stuck,
        "status": status, "failures": failures, "issues": issues,
        "note": "no status proves that the data has no gaps or losses",
        "totals": {k: sum(st[k] for st in stats.values()) for k in (
            "messages", "trades_written", "order_messages", "rejected_trades",
            "duplicate_trades", "duplicate_orders", "sequence_conflicts",
            "shared_sequence_trades", "standby_failures", "errors")},
        "symbols": stats,
    }


def main() -> int:
    global ROTATE_AFTER
    duration = int(os.getenv("WS_SECONDS", "7200"))
    ROTATE_AFTER = int(os.getenv("ROTATE_SECONDS", "3000"))
    if not 30 <= duration <= 21600 or not 60 <= ROTATE_AFTER <= 3300:
        print("WS_SECONDS must be 30..21600 and ROTATE_SECONDS 60..3300")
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
