#!/usr/bin/env python3
"""
Tabdeal Futures history archive builder.

READ ONLY: consumes existing collector run folders. It does not connect to
Tabdeal, use credentials, place orders, or modify input files.

Each input folder must contain trades.csv, events.jsonl and report.json.
The output folder must not already exist; it appears only after a full,
successful build.

Rules
* Runs are told apart by input position, not folder name. Giving the same data
  twice is an error.
* Across runs a repeated trade is kept as often as the run that saw it most.
* A candle is complete only if ONE run with status completed (or
  completed_with_issues) covered the whole window without a gap AND holds
  every archived trade of that window.
* Order inside one (trade time, sequence) group: every run's own order is kept
  when the runs allow it. If they contradict or do not fix the order, a stable
  choice is made (independent of --input order); a candle whose open or close
  depends on it is "order_unverified", never complete.
* sequence_conflict is 1 if ANY run marked the row; each run's value is kept in
  conflict_by_run.
* Rows are kept in SQLite on disk and streamed, so memory does not grow with
  the number of trades.
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import os
import re
import shutil
import signal
import sqlite3
import sys
import tempfile
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from itertools import groupby
from pathlib import Path
from typing import Any

TIMEFRAMES = (1, 5, 15, 30, 60, 240)
GRACE_SECONDS = 2
CLOCK_SKEW = timedelta(seconds=5)     # exchange clock vs. collector clock
LATE_LIMIT = timedelta(seconds=60)    # messages drained while shutting down
MAX_RUN_SECONDS = 31 * 86400
TRUSTED_STATUS = ("completed", "completed_with_issues")
INPUT_FILES = ("trades.csv", "events.jsonl", "report.json")
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
MICRO = timedelta(microseconds=1)
TRADE_FIELDS = (
    "symbol", "sequence", "trade_time_utc", "price", "amount",
    "received_utc", "sequence_conflict",
)
ARCHIVE_FIELDS = (
    "symbol", "sequence", "trade_time_utc", "updated_raw", "price",
    "amount", "side_name", "received_utc", "sequence_conflict",
    "source_runs", "occurrence", "conflict_by_run", "conflict_disagreement",
    "sequence_versions",
)
CANDLE_FIELDS = (
    "symbol", "timeframe_min", "open_time_utc", "close_time_utc",
    "available_utc", "open", "high", "low", "close", "volume",
    "trade_count", "conflict_rows", "is_complete", "incomplete_reason",
    "conflict_disagreement_rows",
)


def parse_time(value: Any) -> datetime:
    if not isinstance(value, str) or not value.strip():
        raise ValueError("missing timestamp")
    parsed = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        raise ValueError(f"timestamp must include timezone: {value!r}")
    return parsed.astimezone(timezone.utc)


def iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).isoformat()


def canonical(value: Decimal) -> str:
    """One spelling per number: 10, 10.0 and 1E+1 all become "10"."""
    text = format(value, "f")
    return text.rstrip("0").rstrip(".") if "." in text else text


def dec(value: Any, field: str, line: int) -> Decimal:
    try:
        result = Decimal(str(value))
    except (InvalidOperation, ValueError):
        raise ValueError(f"trades.csv line {line}: invalid {field}") from None
    if not result.is_finite() or result <= 0:
        raise ValueError(f"trades.csv line {line}: {field} must be finite and positive")
    if not -30 <= result.adjusted() <= 30:
        raise ValueError(f"trades.csv line {line}: {field} out of range")
    return result


def file_hash(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


# ---------------------------------------------------------------- input ----

def load_metadata(run_dir: Path) -> dict:
    """report.json and events.jsonl of one run, strictly validated."""
    for name in INPUT_FILES:
        if not (run_dir / name).is_file():
            raise FileNotFoundError(f"{run_dir}: required file missing: {name}")

    def fail(message: str):
        raise ValueError(f"{run_dir}: {message}")

    report = json.loads((run_dir / "report.json").read_text(encoding="utf-8"))
    if not isinstance(report, dict):
        fail("report.json is not an object")
    started = parse_time(report.get("started_utc"))
    actual = report.get("actual_seconds")
    if type(actual) not in (int, float) or not 0 <= actual <= MAX_RUN_SECONDS:
        fail("invalid actual_seconds")
    ended = started + timedelta(seconds=actual)
    symbols = report.get("symbols")
    if not isinstance(symbols, dict) or not symbols:
        fail("report.json has no symbols information")

    expected, gaps, lossy = {}, {}, set()
    for symbol, stats in symbols.items():
        if not isinstance(stats, dict):
            fail(f"{symbol}: invalid symbol entry")
        count = stats.get("trades_written")
        if type(count) is not int or count < 0:
            fail(f"{symbol}: missing or invalid trades_written")
        expected[symbol] = count
        if not isinstance(stats.get("receive_gaps"), list):
            fail(f"{symbol}: missing receive_gaps list")
        gaps[symbol] = []
        for gap in stats["receive_gaps"]:
            try:
                a, b = parse_time(gap["from_utc"]), parse_time(gap["to_utc"])
            except (KeyError, TypeError, ValueError):
                fail(f"{symbol}: broken receive gap {gap!r}")
            if b < a:
                fail(f"{symbol}: receive gap ends before it starts")
            gaps[symbol].append((a, b))
        # something was received but not written: the place is unknown
        if stats.get("rejected_trades") or any(
                str(e).startswith("processing:") for e in stats.get("error_samples", [])):
            lossy.add(symbol)

    live: dict[str, list] = defaultdict(list)
    opened: dict[str, datetime] = {}
    with (run_dir / "events.jsonl").open(encoding="utf-8") as handle:
        for line_no, line in enumerate(handle, 1):
            if not line.strip():
                continue
            event = json.loads(line)
            kind = event.get("event")
            if kind not in ("subscribed", "disconnected"):
                continue
            symbol = str(event.get("symbol", "")).upper()
            if symbol not in expected:
                fail(f"events.jsonl line {line_no}: symbol not in report")
            at = parse_time(event.get("time_utc"))
            if not started - CLOCK_SKEW <= at <= ended + LATE_LIMIT:
                fail(f"events.jsonl line {line_no}: time outside the run")
            at = min(at, ended)
            if kind == "subscribed":
                opened.setdefault(symbol, at)
            elif symbol in opened:
                begin = opened.pop(symbol)
                if at > begin:
                    live[symbol].append((begin, at))
    for symbol, begin in opened.items():
        if ended > begin:
            live[symbol].append((begin, ended))

    status = report.get("status", "unknown")
    trusted = (status in TRUSTED_STATUS and not report.get("interrupted")
               and not report.get("stuck_threads"))
    coverage = {s: live.get(s, []) for s in expected
                if trusted and expected[s] > 0 and s not in lossy}
    return {"name": run_dir.name, "started": started, "ended": ended,
            "expected": expected, "gaps": gaps, "coverage_by_symbol": coverage,
            "report_status": status, "coverage_trusted": trusted}


def iter_trades(run_dir: Path, run: dict, label: str):
    """Validated rows of one trades.csv, one at a time."""
    path = run_dir / "trades.csv"
    with path.open("rb") as handle:
        handle.seek(0, os.SEEK_END)
        if handle.tell():
            handle.seek(-1, os.SEEK_END)
            if handle.read(1) != b"\n":
                raise ValueError(f"{path}: last line is cut off")
    counts: dict[str, int] = defaultdict(int)
    with path.open(newline="", encoding="utf-8") as handle:
        reader = csv.DictReader(handle)
        missing = [n for n in TRADE_FIELDS if n not in (reader.fieldnames or [])]
        if missing:
            raise ValueError(f"{path}: missing columns: {', '.join(missing)}")
        for line_no, row in enumerate(reader, 2):
            def fail(message: str):
                raise ValueError(f"{path}: trades.csv line {line_no}: {message}")

            if None in row or None in row.values():
                fail("wrong number of columns")
            symbol = row["symbol"].upper().strip()
            if not re.fullmatch(r"[A-Z0-9]{1,15}_[A-Z0-9]{1,15}", symbol):
                fail("invalid symbol")
            try:
                trade_time = parse_time(row["trade_time_utc"])
                received = parse_time(row["received_utc"])
            except ValueError as exc:
                fail(str(exc))
            if received < trade_time - CLOCK_SKEW:
                fail("received before the trade happened")
            if not run["started"] - CLOCK_SKEW <= received <= run["ended"] + LATE_LIMIT:
                fail("received_utc outside the run")
            if not re.fullmatch(r"[0-9]{1,30}", row["sequence"]):
                fail("invalid sequence")
            if row["sequence_conflict"] not in ("0", "1"):
                fail("sequence_conflict must be 0 or 1")
            side, updated = row.get("side_name", ""), row.get("updated_raw", "")
            if side and not re.fullmatch(r"[A-Za-z]{1,10}", side):
                fail("invalid side_name")
            if updated[:1] in ("=", "+", "-", "@", "\t", "\r"):
                fail("unsafe updated_raw")
            price = canonical(dec(row["price"], "price", line_no))
            amount = canonical(dec(row["amount"], "amount", line_no))
            counts[symbol] += 1
            yield {
                "symbol": symbol, "sequence": int(row["sequence"]),
                "trade_time_utc": iso(trade_time), "updated_raw": updated,
                "price": price, "amount": amount, "side_name": side,
                "received_utc": iso(received),
                "sequence_conflict": int(row["sequence_conflict"]),
                "_trade_dt": trade_time, "_received_dt": received,
                "_signature": (symbol, int(row["sequence"]), iso(trade_time),
                               price, amount, side),
                "_run": label, "_line": line_no,
            }
    for symbol in set(counts) | set(run["expected"]):
        if counts.get(symbol, 0) != run["expected"].get(symbol, 0):
            raise ValueError(
                f"{path}: {symbol} has {counts.get(symbol, 0)} rows but report.json "
                f"says trades_written={run['expected'].get(symbol, 0)}")


def load_run(run_dir: Path) -> dict:
    """One whole run in memory (for inspection; build() streams instead)."""
    run = load_metadata(run_dir)
    run["trades"] = list(iter_trades(run_dir, run, run_dir.name))
    return run


# ------------------------------------------------------------- merging ----

def is_subsequence(short: list, long: list) -> bool:
    remaining = iter(long)
    return all(item in remaining for item in short)


def merge_with_status(lists: list[list], key=lambda item: item) -> tuple[list, str]:
    """Combine per-run orders of one group.

    key(item) is what makes two items indistinguishable (identical trades).
    Returns (order, status): "" if the runs fix the order, "ambiguous" if more
    than one order fits them, "conflict" if they contradict each other.
    Ties and contradictions follow the longest list, then the smallest content,
    so the result never depends on the order the runs were given in.
    """
    lists = sorted(lists, key=lambda items: (-len(items), [key(i) for i in items], items))
    lead = lists[0]
    lead_keys = [key(i) for i in lead]
    # a run that saw part of what the lead saw, in the same order, adds nothing
    others = [l for l in lists[1:]
              if not is_subsequence([key(i) for i in l], lead_keys)]
    if not others:
        return list(lead), ""

    rank: dict = {}
    for items in [lead] + others:
        for item in items:
            rank.setdefault(item, len(rank))
    after: dict = {item: set() for item in rank}
    waiting = {item: 0 for item in rank}
    for items in [lead] + others:
        for first, second in zip(items, items[1:]):
            if second not in after[first]:
                after[first].add(second)
                waiting[second] += 1

    order, left = [], set(rank)
    conflict = ambiguous = False
    while left:
        ready = [item for item in left if not waiting[item]]
        if not ready:
            conflict, ready = True, list(left)   # cycle: break it predictably
        elif len(ready) > 1:
            ambiguous = True
        chosen = min(ready, key=rank.__getitem__)
        order.append(chosen)
        left.remove(chosen)
        for item in after[chosen]:
            waiting[item] -= 1
    # identical trades cannot be matched between runs with certainty
    if len({key(i) for i in rank}) < len(rank):
        ambiguous = True
    return order, "conflict" if conflict else "ambiguous" if ambiguous else ""


def merge_order(lists: list[list]) -> list:
    return merge_with_status(lists)[0]


def reconcile_trades(runs: list[dict]) -> list[dict]:
    """Each trade as often as the run that saw it most, in merged order."""
    groups: dict[tuple, dict] = defaultdict(lambda: defaultdict(list))
    for run in runs:
        for row in run["trades"]:
            key = (row["symbol"], row["_trade_dt"], int(row["sequence"]))
            groups[key][row["_run"]].append(row)

    output = []
    for key in sorted(groups):
        orders, found, sources = [], {}, defaultdict(set)
        for name in sorted(groups[key]):
            seen: dict[tuple, int] = defaultdict(int)
            order = []
            for row in sorted(groups[key][name], key=lambda r: r["_line"]):
                signature = row["_signature"]
                seen[signature] += 1
                item = (signature, seen[signature])
                order.append(item)
                sources[signature].add(name)
                found.setdefault(item, {})[name] = row
            orders.append(order)
        merged, status = merge_with_status(orders, key=lambda item: item[0])
        # only differing prices make open/close depend on the order
        uncertain = bool(status) and len({item[0][3] for item in merged}) > 1  # [3] is price
        versions = len({item[0] for item in merged})
        for position, item in enumerate(merged):
            by_run = found[item]
            # latest receipt: never claims the row was available earlier
            row = max(by_run.values(), key=lambda r: (
                r["_received_dt"], str(r.get("updated_raw", ""))))
            flags = {name: int(r["sequence_conflict"]) for name, r in by_run.items()}
            clean = {k: row[k] for k in ARCHIVE_FIELDS if k in row}
            clean.update(
                source_runs=";".join(sorted(sources[item[0]])), occurrence=item[1],
                sequence_conflict=max(flags.values()),
                conflict_by_run=";".join(f"{n}={flags[n]}" for n in sorted(flags)),
                conflict_disagreement=int(len(set(flags.values())) > 1),
                sequence_versions=versions,
                _trade_dt=row["_trade_dt"], _received_dt=row["_received_dt"],
                _line=row["_line"], _order=position, _runs=frozenset(by_run),
                _order_status=status, _uncertain=uncertain)
            output.append(clean)
    return output


# ------------------------------------------------------------- candles ----

def bucket_start(moment: datetime, minutes: int) -> datetime:
    size = timedelta(minutes=minutes)
    return EPOCH + (moment - EPOCH) // size * size


def merge_intervals(intervals: list[tuple[datetime, datetime]]) -> list[tuple[datetime, datetime]]:
    merged: list[list[datetime]] = []
    for start, end in sorted(intervals):
        if end <= start:
            continue
        if not merged or start > merged[-1][1]:
            merged.append([start, end])
        else:
            merged[-1][1] = max(merged[-1][1], end)
    return [(a, b) for a, b in merged]


def covered(start: datetime, end: datetime,
            intervals: list[tuple[datetime, datetime]]) -> bool:
    return any(a <= start and b >= end for a, b in intervals)


def overlaps(start: datetime, end: datetime,
             intervals: list[tuple[datetime, datetime]]) -> bool:
    return any(a < end and b > start for a, b in intervals)


def window_reason(start: datetime, end: datetime, live: list, gaps: list) -> str:
    if overlaps(start, end, gaps):
        return "receive_gap"
    return "" if covered(start, end, live) else "not_fully_connected"


class Bucket:
    """Running OHLCV of one window; holds no trade rows."""

    def __init__(self, symbol: str, start: datetime, minutes: int) -> None:
        self.symbol, self.start, self.minutes = symbol, start, minutes
        self.end = start + timedelta(minutes=minutes)
        self.open = self.high = self.low = self.close = None
        self.volume, self.count, self.conflicts = Decimal("0"), 0, 0
        self.available = self.end + timedelta(seconds=GRACE_SECONDS)
        self.per_run: dict[str, int] = defaultdict(int)
        self.disagreements = 0
        self.open_uncertain = self.close_uncertain = False

    def add(self, row: dict) -> None:
        price = Decimal(row["price"])
        if self.open is None:
            self.open = self.high = self.low = price
            self.open_uncertain = row.get("_uncertain", False)
        self.close_uncertain = row.get("_uncertain", False)
        self.disagreements += int(row.get("conflict_disagreement", 0))
        self.high, self.low, self.close = max(self.high, price), min(self.low, price), price
        self.volume += Decimal(row["amount"])
        self.count += 1
        self.conflicts += int(row["sequence_conflict"])
        self.available = max(self.available, row["_received_dt"])
        for name in row.get("_runs", ()):
            self.per_run[name] += 1

    def candle(self, reason: str) -> dict:
        if not reason and (self.open_uncertain or self.close_uncertain):
            reason = "order_unverified"
        return {
            "symbol": self.symbol, "timeframe_min": self.minutes,
            "open_time_utc": iso(self.start), "close_time_utc": iso(self.end),
            "available_utc": iso(self.available),
            "open": canonical(self.open), "high": canonical(self.high),
            "low": canonical(self.low), "close": canonical(self.close),
            "volume": canonical(self.volume), "trade_count": self.count,
            "conflict_rows": self.conflicts,
            "is_complete": int(not reason), "incomplete_reason": reason,
            "conflict_disagreement_rows": self.disagreements,
        }


def build_candles(trades: list[dict], coverage: dict[str, list],
                  gaps: dict[str, list], minutes: int) -> list[dict]:
    """Candles for one coverage source (used by tests and ad-hoc analysis)."""
    buckets: dict[tuple, Bucket] = {}
    for row in sorted(trades, key=lambda r: (
            r["symbol"], r["_trade_dt"], int(r["sequence"]),
            r.get("_order", 0), r["_received_dt"], r["occurrence"])):
        start = bucket_start(row["_trade_dt"], minutes)
        key = (row["symbol"], start)
        if key not in buckets:
            buckets[key] = Bucket(row["symbol"], start, minutes)
        buckets[key].add(row)
    return [b.candle(window_reason(b.start, b.end, coverage.get(b.symbol, []),
                                   gaps.get(b.symbol, [])))
            for _, b in sorted(buckets.items())]


def archive_reason(bucket: Bucket, runs: list[dict]) -> str:
    """Complete only if one run covered the window and saw every trade in it."""
    reasons = set()
    for run in runs:
        reason = window_reason(
            bucket.start, bucket.end,
            run["coverage_by_symbol"].get(bucket.symbol, []),
            run["gaps"].get(bucket.symbol, []))
        if not reason:
            if bucket.per_run.get(run["label"], 0) == bucket.count:
                return ""
            reason = "runs_disagree"
        reasons.add(reason)
    for reason in ("runs_disagree", "receive_gap"):
        if reason in reasons:
            return reason
    return "not_fully_connected"


def empty_windows(runs: list[dict], symbol: str, minutes: int, have: set):
    """Windows fully observed by some run that contain no trade."""
    size, found = timedelta(minutes=minutes), set()
    for run in runs:
        for a, b in run["coverage_by_symbol"].get(symbol, []):
            start = bucket_start(a, minutes)
            while start + size <= b:
                if (start >= a and start not in have
                        and not overlaps(start, start + size, run["gaps"].get(symbol, []))):
                    found.add(start)
                start += size
    return sorted(found)


# --------------------------------------------------------------- build ----

SCHEMA = """CREATE TABLE t (symbol TEXT, time INTEGER, seq TEXT, run INTEGER,
 line INTEGER, price TEXT, amount TEXT, side TEXT, updated TEXT,
 received INTEGER, conflict INTEGER)"""


def store_run(db: sqlite3.Connection, index: int, run_dir: Path, run: dict) -> int:
    rows = iter_trades(run_dir, run, run["label"])
    before = db.total_changes
    db.executemany("INSERT INTO t VALUES (?,?,?,?,?,?,?,?,?,?,?)", (
        (r["symbol"], (r["_trade_dt"] - EPOCH) // MICRO, f"{r['sequence']:030d}",
         index, r["_line"], r["price"], r["amount"], r["side_name"],
         r["updated_raw"], (r["_received_dt"] - EPOCH) // MICRO,
         r["sequence_conflict"]) for r in rows))
    return db.total_changes - before


def stored_groups(db: sqlite3.Connection, labels: list[str]):
    """Yield (symbol, time, sequence) groups as rows, in final order."""
    cursor = db.execute("SELECT * FROM t ORDER BY symbol, time, seq, run, line")
    for _, group in groupby(cursor, key=lambda r: r[:3]):
        runs: dict[int, list] = defaultdict(list)
        for (symbol, when, seq, run, line, price, amount, side, updated,
             received, conflict) in group:
            moment, got = EPOCH + when * MICRO, EPOCH + received * MICRO
            runs[run].append({
                "symbol": symbol, "sequence": int(seq), "trade_time_utc": iso(moment),
                "updated_raw": updated, "price": price, "amount": amount,
                "side_name": side, "received_utc": iso(got),
                "sequence_conflict": conflict, "_trade_dt": moment,
                "_received_dt": got, "_run": labels[run], "_line": line,
                "_signature": (symbol, int(seq), iso(moment), price, amount, side)})
        yield reconcile_trades([{"trades": rows} for rows in runs.values()])


def write_outputs(db: sqlite3.Connection, runs: list[dict], stage: Path) -> tuple:
    handles = []

    def writer(name: str, fields: tuple):
        handle = (stage / name).open("w", newline="", encoding="utf-8")
        handles.append(handle)
        out = csv.DictWriter(handle, fieldnames=fields, extrasaction="ignore")
        out.writeheader()
        return out

    try:
        archive = writer("trades_archive.csv", ARCHIVE_FIELDS)
        files = {m: writer(f"candles_{m}m.csv", CANDLE_FIELDS) for m in TIMEFRAMES}
        empty = writer("empty_windows.csv", ("symbol", "timeframe_min", "open_time_utc"))
        counts = {str(m): {"candles": 0, "complete": 0, "incomplete": 0,
                           "empty_windows": 0} for m in TIMEFRAMES}
        current: dict[int, Bucket] = {}
        have: dict[tuple, set] = defaultdict(set)
        total = 0
        quality = {"conflict_disagreement_rows": 0, "order_conflict_groups": 0,
                   "order_ambiguous_groups": 0}

        def flush(minutes: int) -> None:
            bucket = current.pop(minutes, None)
            if bucket is None:
                return
            candle = bucket.candle(archive_reason(bucket, runs))
            files[minutes].writerow(candle)
            tally = counts[str(minutes)]
            tally["candles"] += 1
            tally["complete" if candle["is_complete"] else "incomplete"] += 1
            have[bucket.symbol, minutes].add(bucket.start)

        for group in stored_groups(db, [r["label"] for r in runs]):
            status = group[0]["_order_status"]
            if status:
                quality[f"order_{status}_groups"] += 1
            for row in group:
                quality["conflict_disagreement_rows"] += row["conflict_disagreement"]
                archive.writerow(row)
                total += 1
                for minutes in TIMEFRAMES:
                    start = bucket_start(row["_trade_dt"], minutes)
                    bucket = current.get(minutes)
                    if bucket is None or (bucket.symbol, bucket.start) != (row["symbol"], start):
                        flush(minutes)
                        bucket = current[minutes] = Bucket(row["symbol"], start, minutes)
                    bucket.add(row)
        for minutes in TIMEFRAMES:
            flush(minutes)

        symbols = sorted({s for r in runs for s in r["expected"]})
        for symbol in symbols:
            for minutes in TIMEFRAMES:
                for start in empty_windows(runs, symbol, minutes, have[symbol, minutes]):
                    empty.writerow({"symbol": symbol, "timeframe_min": minutes,
                                    "open_time_utc": iso(start)})
                    counts[str(minutes)]["empty_windows"] += 1
        return total, counts, symbols, quality
    finally:
        for handle in handles:
            handle.close()


def build(input_dirs: list[Path], output: Path) -> dict:
    output = Path(output)
    if os.path.lexists(output):
        raise FileExistsError(f"output already exists; refusing to overwrite: {output}")
    if not input_dirs:
        raise ValueError("at least one --input directory is required")

    paths, runs, hashes, seen = [], [], [], {}
    for index, path in enumerate(input_dirs):
        path = Path(path).resolve()
        run = load_metadata(path)
        digest = {name: file_hash(path / name) for name in INPUT_FILES}
        # same report, or the same non-empty trades, means the same run again
        keys = [("report", digest["report.json"])]
        if sum(run["expected"].values()):
            keys.append(("trades", digest["trades.csv"]))
        for key in keys:
            if key in seen:
                raise ValueError(f"duplicate input: {path} repeats {seen[key]}")
            seen[key] = path
        run["label"] = f"{index + 1:04d}-{re.sub(r'[^A-Za-z0-9._-]', '_', path.name)}"
        paths.append(path)
        runs.append(run)
        hashes.append(digest)

    output.parent.mkdir(parents=True, exist_ok=True)
    stage = Path(tempfile.mkdtemp(prefix=f".{output.name}.partial-", dir=output.parent))
    try:
        db = sqlite3.connect(stage / "work.sqlite")
        try:
            db.execute("PRAGMA journal_mode=OFF")
            db.execute("PRAGMA synchronous=OFF")
            db.execute(SCHEMA)
            sizes = [store_run(db, i, p, r) for i, (p, r) in enumerate(zip(paths, runs))]
            db.execute("CREATE INDEX o ON t (symbol, time, seq, run, line)")
            db.commit()
            total, counts, symbols, quality = write_outputs(db, runs, stage)
        finally:
            db.close()
        (stage / "work.sqlite").unlink()
        for path, digest in zip(paths, hashes):
            if any(file_hash(path / n) != digest[n] for n in INPUT_FILES):
                raise ValueError(f"{path}: input changed during the build")

        coverage_json = {
            "warning": (
                "merged_live_intervals is the UNION of several runs, for overview "
                "only. It is NOT continuous coverage by any single run and must not "
                "be used to decide whether a candle is complete. Use per_run, or "
                "is_complete in the candle files."),
            "symbols": {s: {
                "merged_live_intervals": [[iso(a), iso(b)] for a, b in merge_intervals(
                    [i for r in runs for i in r["coverage_by_symbol"].get(s, [])])],
                "merged_from_runs": [r["label"] for r in runs
                                     if r["coverage_by_symbol"].get(s)],
                "per_run": [{
                    "run": r["label"], "coverage_trusted": r["coverage_trusted"],
                    "live_intervals": [[iso(a), iso(b)] for a, b in
                                       r["coverage_by_symbol"].get(s, [])],
                    "receive_gaps": [[iso(a), iso(b)] for a, b in r["gaps"].get(s, [])],
                } for r in runs],
            } for s in symbols},
        }
        (stage / "coverage.json").write_text(
            json.dumps(coverage_json, ensure_ascii=False, indent=2), encoding="utf-8")
        report = {
            "mode": "OFFLINE_READ_ONLY_ARCHIVE",
            "network_used": False, "api_key_used": False, "trading_enabled": False,
            "historical_download_performed": False,
            "input_runs": [{
                "label": r["label"], "name": r["name"], "status": r["report_status"],
                "coverage_trusted": r["coverage_trusted"], "trade_rows": size,
                "sha256": digest,
            } for r, size, digest in zip(runs, sizes, hashes)],
            "input_run_count": len(runs),
            "archive_trade_rows": total,
            "timeframes_minutes": list(TIMEFRAMES),
            "candles": counts,
            "merge_quality": quality,
            "note": (
                "This tool only archives supplied collector output. It cannot recover "
                "trades that were never collected, and hashes identify inputs but do "
                "not prove they were not altered before this build."
            ),
        }
        (stage / "archive_report.json").write_text(
            json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
        if os.path.lexists(output):
            raise FileExistsError(f"output appeared during the build: {output}")
        mask = os.umask(0)
        os.umask(mask)
        os.chmod(stage, 0o777 & ~mask)  # mkdtemp creates it owner-only
        os.rename(stage, output)
    except BaseException:
        shutil.rmtree(stage, ignore_errors=True)
        raise
    return report


def _terminate(*_: Any) -> None:
    raise KeyboardInterrupt


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", action="append", type=Path, required=True,
                        help="collector run directory; repeat for multiple runs")
    parser.add_argument("--output", type=Path, required=True,
                        help="new output directory (must not already exist)")
    args = parser.parse_args(argv)
    previous = signal.signal(signal.SIGTERM, _terminate)
    try:
        report = build(args.input, args.output)
    except KeyboardInterrupt:
        print("ERROR: interrupted; no output written", file=sys.stderr)
        return 130
    except Exception as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2
    finally:
        signal.signal(signal.SIGTERM, previous)
    print(json.dumps(report, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
