#!/usr/bin/env python3
"""
Offline candle builder for the Tabdeal Futures trade collector output.

No network, no API key, no orders. Reads trades.csv, events.jsonl and
report.json from one collector run; writes 1, 5, 15 and 30 minute candles.

* Every valid row of trades.csv is used, including sequence_conflict=1.
* Trades are ordered by (trade time UTC, sequence, order in the file).
* Candles are aligned to the UTC clock: [open_time, close_time).
* is_complete=0 when the full candle window was not continuously observed.
* A candle is usable only at available_utc, never earlier.
* GRACE is a practical late-message buffer, not a guarantee that no later
  trade can arrive. A later-arriving trade delays availability when present
  in this input run; it does not make the source exchange's feed lossless.
* Windows without any trade get no candle; no price is invented.
"""

from __future__ import annotations

import argparse
import csv
import json
import sys
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path

TIMEFRAMES = (1, 5, 15, 30)
GRACE = timedelta(seconds=2)
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
FIELDS = ["symbol", "timeframe_min", "open_time_utc", "close_time_utc",
          "available_utc", "open", "high", "low", "close", "volume",
          "trade_count", "conflict_rows", "is_complete", "incomplete_reason"]


def parse_time(text: str) -> datetime:
    moment = datetime.fromisoformat(text)
    if moment.tzinfo is None:
        raise ValueError(f"timestamp without timezone: {text!r}")
    return moment.astimezone(timezone.utc)


def load_trades(path: Path) -> list[dict]:
    """Load every row; reject malformed rows rather than silently skipping."""
    trades = []
    with open(path, newline="", encoding="utf-8") as handle:
        reader = csv.DictReader(handle)
        required = {"symbol", "sequence", "trade_time_utc", "received_utc",
                    "price", "amount", "sequence_conflict"}
        missing = required - set(reader.fieldnames or [])
        if missing:
            raise ValueError(f"{path.name}: missing CSV columns: {sorted(missing)}")
        for line, row in enumerate(reader, 2):
            try:
                symbol = row["symbol"].strip()
                if not symbol:
                    raise ValueError("symbol must not be empty")
                sequence = int(row["sequence"])
                if sequence < 0:
                    raise ValueError("sequence must be non-negative")
                conflict = int(row["sequence_conflict"])
                if conflict not in (0, 1):
                    raise ValueError("sequence_conflict must be 0 or 1")
                trade = {
                    "symbol": symbol,
                    "sequence": sequence,
                    "time": parse_time(row["trade_time_utc"]),
                    "received": parse_time(row["received_utc"]),
                    "price": Decimal(row["price"]),
                    "amount": Decimal(row["amount"]),
                    "conflict": conflict,
                    "line": line,
                }
                if not (trade["price"].is_finite() and trade["price"] > 0
                        and trade["amount"].is_finite() and trade["amount"] > 0):
                    raise ValueError("price and amount must be finite and positive")
            except (KeyError, TypeError, ValueError, ArithmeticError,
                    InvalidOperation) as exc:
                raise ValueError(f"{path.name} line {line}: {exc!r}") from exc
            trades.append(trade)
    trades.sort(key=lambda t: (t["symbol"], t["time"], t["sequence"], t["line"]))
    return trades


def load_coverage(run_dir: Path) -> dict[str, dict]:
    """Build per-symbol continuously subscribed intervals and receive gaps."""
    report = json.loads((run_dir / "report.json").read_text(encoding="utf-8"))
    started = parse_time(report["started_utc"])
    window_end = started + timedelta(seconds=float(report["actual_seconds"]))
    coverage = {
        symbol: {
            "live": [],
            "gaps": [(parse_time(g["from_utc"]), parse_time(g["to_utc"]))
                     for g in state.get("receive_gaps", [])],
        }
        for symbol, state in report["symbols"].items()
    }
    opened: dict[str, datetime] = {}
    events_path = run_dir / "events.jsonl"
    with open(events_path, encoding="utf-8") as handle:
        for line_no, line in enumerate(handle, 1):
            if not line.strip():
                continue
            try:
                event = json.loads(line)
                symbol = event["symbol"]
                when = parse_time(event["time_utc"])
                kind = event["event"]
                if symbol not in coverage:
                    raise ValueError(f"unknown event symbol {symbol!r}")
                if kind == "subscribed":
                    # A second subscribe without a disconnect means the prior
                    # interval cannot be assumed continuously observed.
                    if symbol in opened:
                        coverage[symbol]["live"].append((opened.pop(symbol), when))
                    opened[symbol] = when
                elif kind == "disconnected" and symbol in opened:
                    coverage[symbol]["live"].append((opened.pop(symbol), when))
            except (KeyError, TypeError, ValueError) as exc:
                raise ValueError(f"{events_path.name} line {line_no}: {exc!r}") from exc
    for symbol, start in opened.items():
        coverage[symbol]["live"].append((start, window_end))
    return coverage


def incomplete_reason(start: datetime, end: datetime, cover: dict) -> str:
    # A candle crossing a disconnect/reconnect is incomplete even if both
    # sides of the interval are individually subscribed.
    if not any(a <= start and end <= b for a, b in cover["live"]):
        return "not_fully_connected"
    if any(a < end and start < b for a, b in cover["gaps"]):
        return "receive_gap"
    return ""


def bucket_start(moment: datetime, minutes: int) -> datetime:
    if minutes <= 0:
        raise ValueError("timeframe must be positive")
    size = timedelta(minutes=minutes)
    return EPOCH + (moment - EPOCH) // size * size


def build_candles(trades: list[dict], coverage: dict, minutes: int) -> list[dict]:
    """Build OHLCV; input ordering must match load_trades ordering."""
    if minutes not in TIMEFRAMES:
        raise ValueError(f"unsupported timeframe: {minutes}")
    groups: dict[tuple, list[dict]] = {}
    for trade in trades:
        key = (trade["symbol"], bucket_start(trade["time"], minutes))
        groups.setdefault(key, []).append(trade)
    candles = []
    for (symbol, start), rows in sorted(groups.items()):
        if symbol not in coverage:
            raise ValueError(f"missing coverage for symbol {symbol!r}")
        end = start + timedelta(minutes=minutes)
        reason = incomplete_reason(start, end, coverage[symbol])
        prices = [t["price"] for t in rows]
        # If a trade in this candle arrived late, do not make the candle
        # available until that trade was actually received.
        available = max(end + GRACE, max(t["received"] for t in rows))
        candles.append({
            "symbol": symbol,
            "timeframe_min": minutes,
            "open_time_utc": start.isoformat(),
            "close_time_utc": end.isoformat(),
            "available_utc": available.isoformat(),
            "open": prices[0],
            "high": max(prices),
            "low": min(prices),
            "close": prices[-1],
            "volume": sum((t["amount"] for t in rows), Decimal("0")),
            "trade_count": len(rows),
            "conflict_rows": sum(t["conflict"] for t in rows),
            "is_complete": int(not reason),
            "incomplete_reason": reason,
        })
    return candles


def usable_at(candles: list[dict], moment: datetime) -> list[dict]:
    """Return complete candles whose availability timestamp has passed."""
    if moment.tzinfo is None:
        raise ValueError("moment must be timezone-aware")
    now = moment.astimezone(timezone.utc)
    return [c for c in candles
            if c["is_complete"] and parse_time(c["available_utc"]) <= now]


def empty_windows(candles: list[dict], coverage: dict, minutes: int) -> int:
    """Count fully observed windows with no trade; never create fake candles."""
    have = {(c["symbol"], c["open_time_utc"]) for c in candles}
    size, count = timedelta(minutes=minutes), 0
    for symbol, cover in coverage.items():
        for a, b in cover["live"]:
            start = bucket_start(a, minutes)
            while start + size <= b:
                if (start >= a and (symbol, start.isoformat()) not in have
                        and not incomplete_reason(start, start + size, cover)):
                    count += 1
                start += size
    return count


def build(run_dir: Path, out_dir: Path) -> dict:
    trades = load_trades(run_dir / "trades.csv")
    coverage = load_coverage(run_dir)
    out_dir.mkdir(parents=True, exist_ok=False)
    summary = {"trades_used": len(trades), "timeframes": {},
               "completeness_note": (
                   "is_complete means the full candle window was covered by one "
                   "continuous subscription interval with no recorded receive gap; "
                   "it does not prove the exchange feed had no lost trades."),
               "late_data_note": (
                   f"available_utc is no earlier than candle close plus {GRACE.total_seconds():g}s "
                   "and no earlier than the latest received trade in that candle. "
                   "Trades arriving after the grace period can still revise historical candles.")}
    for minutes in TIMEFRAMES:
        candles = build_candles(trades, coverage, minutes)
        with open(out_dir / f"candles_{minutes}m.csv", "w", newline="",
                  encoding="utf-8") as handle:
            writer = csv.DictWriter(handle, FIELDS)
            writer.writeheader()
            writer.writerows(candles)
        summary["timeframes"][f"{minutes}m"] = {
            "candles": len(candles),
            "complete": sum(c["is_complete"] for c in candles),
            "empty_windows": empty_windows(candles, coverage, minutes),
            "trades_in_candles": sum(c["trade_count"] for c in candles),
        }
    (out_dir / "candle_report.json").write_text(
        json.dumps(summary, indent=2), encoding="utf-8")
    return summary


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.strip().splitlines()[0])
    parser.add_argument("--input", required=True, type=Path,
                        help="folder of one collector run")
    parser.add_argument("--output", required=True, type=Path,
                        help="new folder for the candle files")
    args = parser.parse_args()
    print(json.dumps(build(args.input, args.output), indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
