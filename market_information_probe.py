#!/usr/bin/env python3
"""
Tabdeal Market Information Probe (READ-ONLY diagnostic).

Source of the subscription text: https://docs.tabdeal.org/ (broadcast socket,
"market information": BASE_QUOTE_market_information, sent as plain text).

Two connections run at the same time with identical code:
  target  -> BTC_USDT_market_information
  control -> BTC_USDT   (already known to deliver trade/order messages)
If the control receives data and the target does not, the connection and the
receive path work and the silence is specific to the target channel.

No API key, no account or order endpoints, no trading.
"""
from __future__ import annotations

import argparse
import json
import math
import threading
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

WS_URL = "wss://api1.tabdeal.org/special_margin/broadcast/"
TARGET_CHANNEL = "BTC_USDT_market_information"
CONTROL_CHANNEL = "BTC_USDT"
DEFAULT_DURATION_SECONDS = 300
OUTPUT_ROOT = Path("market_information_probe_output")

CONNECT_TIMEOUT = 20.0
RECV_TIMEOUT = 2.0
PING_EVERY = 20.0
OPCODE_TEXT, OPCODE_BINARY, OPCODE_CLOSE = 0x1, 0x2, 0x8
SAMPLE_LIMIT = 10

MARK_KEYS = {"markprice", "mark_price", "mark"}
FUNDING_KEYS = {"fundingrate", "funding_rate", "funding", "nextfundingtime",
                "next_funding_time", "fundingtime", "funding_time"}


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def default_connect(url: str):
    import websocket  # websocket-client==1.8.0, same library as the collectors
    return websocket.create_connection(url, timeout=CONNECT_TIMEOUT)


def is_timeout(exc: BaseException) -> bool:
    return isinstance(exc, TimeoutError) or type(exc).__name__ == "WebSocketTimeoutException"


def parse_message(text: str) -> tuple[str, Any]:
    try:
        return "VALID_JSON", json.loads(text)
    except (ValueError, TypeError):
        return "INVALID_JSON", None


def walk_fields(value: Any, path: str = "$"):
    """Yield (path, key, value) for every dict key at any depth."""
    if isinstance(value, dict):
        for key, child in value.items():
            yield f"{path}.{key}", str(key), child
            yield from walk_fields(child, f"{path}.{key}")
    elif isinstance(value, list):
        for child in value:
            yield from walk_fields(child, f"{path}[]")


def field_category(key: str) -> str | None:
    name = key.strip().lower()
    if name in MARK_KEYS:
        return "mark"
    if name in FUNDING_KEYS:
        return "funding"
    return None


def is_finite_number(value: Any) -> bool:
    if isinstance(value, bool):
        return False
    try:
        return math.isfinite(float(value))
    except (TypeError, ValueError, OverflowError):
        return False


class ChannelStats:
    def __init__(self, role: str, channel: str):
        self.role = role
        self.channel = channel
        self.connection_attempts = 0
        self.successful_connections = 0
        self.disconnects: list[dict[str, Any]] = []
        self.messages = 0
        self.valid_json = 0
        self.invalid_json = 0
        self.pings_sent = 0
        self.first_message_after_seconds: float | None = None
        self.samples: list[str] = []
        self.non_json_texts: list[str] = []
        self.key_paths: dict[str, int] = {}
        self.matches: dict[str, dict[str, Any]] = {}
        self.errors: list[str] = []

    def add_message(self, text: str, elapsed: float) -> tuple[str, Any]:
        self.messages += 1
        if self.first_message_after_seconds is None:
            self.first_message_after_seconds = round(elapsed, 3)
        if len(self.samples) < SAMPLE_LIMIT:
            self.samples.append(text[:2000])
        status, parsed = parse_message(text)
        if status == "VALID_JSON":
            self.valid_json += 1
            for path, key, value in walk_fields(parsed):
                self.key_paths[path] = self.key_paths.get(path, 0) + 1
                category = field_category(key)
                if category:
                    entry = self.matches.setdefault(path, {
                        "category": category, "count": 0, "first_value": value,
                        "first_value_is_number": is_finite_number(value)})
                    entry["count"] += 1
                    entry["last_value"] = value
        else:
            self.invalid_json += 1
            if len(self.non_json_texts) < SAMPLE_LIMIT:
                self.non_json_texts.append(text[:2000])
        return status, parsed

    def as_dict(self) -> dict[str, Any]:
        data = dict(vars(self))
        data["disconnect_count"] = len(self.disconnects)
        return data


def conclude(target: ChannelStats, control: ChannelStats) -> str:
    if target.successful_connections == 0:
        return "TARGET_CONNECTION_FAILED"
    if target.messages:
        if target.matches:
            return "TARGET_DATA_WITH_MARK_OR_FUNDING_FIELD_NAMES"
        if target.valid_json:
            return "TARGET_DATA_WITHOUT_MARK_OR_FUNDING_FIELD_NAMES"
        return "TARGET_ONLY_NON_JSON_MESSAGES"
    if control.messages:
        return "TARGET_SILENT_CONTROL_RECEIVING"
    return "BOTH_SILENT_OR_FAILED_INCONCLUSIVE"


class Probe:
    def __init__(self, duration: float, output_root: Path = OUTPUT_ROOT,
                 connect: Callable[[str], Any] = default_connect,
                 reconnect_base: float = 1.0, reconnect_max: float = 20.0):
        self.duration = duration
        self.connect = connect
        self.reconnect_base = reconnect_base
        self.reconnect_max = reconnect_max
        self.run_id = (datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
                       + "_" + uuid.uuid4().hex[:8])
        self.run_dir = Path(output_root) / f"run_{self.run_id}"
        self.run_dir.mkdir(parents=True, exist_ok=False)
        self.raw_path = self.run_dir / "market_information_raw.jsonl"
        self.report_path = self.run_dir / "probe_report.json"
        self.raw_path.touch()
        self.lock = threading.Lock()
        self.stop = threading.Event()
        self.target = ChannelStats("target", TARGET_CHANNEL)
        self.control = ChannelStats("control", CONTROL_CHANNEL)
        self.started_utc = utc_now()
        self.started = time.monotonic()
        self.deadline = self.started + duration

    def _record(self, record: dict[str, Any]) -> None:
        with self.lock, self.raw_path.open("a", encoding="utf-8") as handle:
            handle.write(json.dumps(record, ensure_ascii=False) + "\n")

    def _active(self) -> bool:
        return not self.stop.is_set() and time.monotonic() < self.deadline

    def _receive(self, ws: Any, stats: ChannelStats) -> str:
        """Read one connection until the deadline. Returns a disconnect reason."""
        ws.settimeout(RECV_TIMEOUT)
        next_ping = time.monotonic() + PING_EVERY
        while self._active():
            if time.monotonic() >= next_ping:
                ws.ping()
                stats.pings_sent += 1
                next_ping += PING_EVERY
            try:
                opcode, data = ws.recv_data()
            except Exception as exc:
                if is_timeout(exc):
                    continue
                raise
            if opcode == OPCODE_CLOSE:
                code = int.from_bytes(data[:2], "big") if len(data) >= 2 else None
                reason = data[2:].decode("utf-8", "replace") if len(data) > 2 else ""
                return f"server_close code={code} reason={reason!r}"
            if opcode not in (OPCODE_TEXT, OPCODE_BINARY):
                continue
            text = data.decode("utf-8", "replace") if isinstance(data, bytes) else str(data)
            status, parsed = stats.add_message(text, time.monotonic() - self.started)
            self._record({
                "run_id": self.run_id, "role": stats.role, "channel": stats.channel,
                "received_utc": utc_now(), "parse_status": status,
                "raw_message": text, "parsed_json": parsed})
        return ""

    def _run_channel(self, stats: ChannelStats) -> None:
        backoff = self.reconnect_base
        while self._active():
            stats.connection_attempts += 1
            ws = None
            reason = ""
            try:
                ws = self.connect(WS_URL)
                stats.successful_connections += 1
                ws.send(stats.channel)  # plain text, as documented
                received_before = stats.messages
                reason = self._receive(ws, stats)
                if stats.messages > received_before:
                    backoff = self.reconnect_base
            except Exception as exc:
                reason = f"{type(exc).__name__}: {exc}"
                stats.errors.append(reason)
            finally:
                if ws is not None:
                    try:
                        ws.close()
                    except Exception:
                        pass
            if not reason or not self._active():
                break
            stats.disconnects.append({"utc": utc_now(), "reason": reason})
            self.stop.wait(min(backoff, max(0.0, self.deadline - time.monotonic())))
            backoff = min(backoff * 2, self.reconnect_max)

    def run(self) -> dict[str, Any]:
        threads = [threading.Thread(target=self._run_channel, args=(s,), daemon=True)
                   for s in (self.target, self.control)]
        for thread in threads:
            thread.start()
        try:
            for thread in threads:
                thread.join()
        except KeyboardInterrupt:
            self.stop.set()
            for thread in threads:
                thread.join(timeout=CONNECT_TIMEOUT)
        return self.report()

    def report(self) -> dict[str, Any]:
        result = {
            "run_id": self.run_id,
            "websocket_url": WS_URL,
            "mode": "READ_ONLY",
            "api_key_used": False,
            "trading_or_orders_enabled": False,
            "started_utc": self.started_utc,
            "finished_utc": utc_now(),
            "elapsed_seconds": round(time.monotonic() - self.started, 3),
            "conclusion": conclude(self.target, self.control),
            "target": self.target.as_dict(),
            "control": self.control.as_dict(),
            "interpretation": ("Silence does not prove the channel is unsupported. "
                               "Field names do not prove official exchange meaning."),
        }
        self.report_path.write_text(
            json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
        return result


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Read-only Tabdeal market-information probe")
    parser.add_argument("--duration", type=int, default=DEFAULT_DURATION_SECONDS)
    args = parser.parse_args(argv)
    if args.duration <= 0:
        parser.error("--duration must be positive")
    import websocket  # noqa: F401  fail loudly if the dependency is missing
    probe = Probe(args.duration)
    report = probe.run()
    print(json.dumps({
        "conclusion": report["conclusion"],
        "target_messages": report["target"]["messages"],
        "control_messages": report["control"]["messages"],
        "target_samples": report["target"]["samples"][:3],
        "target_errors": report["target"]["errors"][:3],
        "report": str(probe.report_path),
    }, ensure_ascii=False, indent=2))
    # Non-zero only when the run itself could not test anything.
    failed = report["conclusion"] in ("TARGET_CONNECTION_FAILED",
                                      "BOTH_SILENT_OR_FAILED_INCONCLUSIVE")
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
