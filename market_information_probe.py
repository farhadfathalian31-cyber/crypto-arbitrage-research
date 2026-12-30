#!/usr/bin/env python3
"""
Tabdeal Market Information Probe.

READ-ONLY diagnostic. Uses only the documented Tabdeal Broadcast endpoint
and the documented plain-text channel subscription used by this probe.
No API credentials, order endpoints, or trading actions are present.

Important: unless the server sends an unambiguous acknowledgement/error,
subscription status remains UNKNOWN. Field-name matches are observations,
not proof that a field has official exchange semantics.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import math
import re
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import websockets

WS_URL = "wss://api1.tabdeal.org/special_margin/broadcast/"
CHANNEL = "BTC_USDT_market_information"
DEFAULT_DURATION_SECONDS = 300
OUTPUT_ROOT = Path("market_information_probe_output")

# Exact aliases only. Possible aliases are deliberately narrower and are
# reported separately; neither category asserts exchange semantics.
EXACT_MARK_KEYS = {"markprice", "mark_price"}
POSSIBLE_MARK_KEYS = {"mark", "mark_px", "markpricevalue"}
EXACT_FUNDING_KEYS = {"fundingrate", "funding_rate"}
POSSIBLE_FUNDING_KEYS = {"funding", "fundingratevalue", "funding_rate_value"}

ACK_WORDS = {"subscribed", "subscription_success", "subscribe_success", "success"}
ERROR_WORDS = {"error", "failed", "failure", "subscription_error", "subscribe_error"}
HEARTBEAT_WORDS = {"ping", "pong", "heartbeat"}
CONNECTION_WORDS = {"connected", "connection_established", "disconnected", "connection_closed"}


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def normalized_key(key: Any) -> str:
    return str(key).strip().lower()


def parse_message(raw_message: Any) -> tuple[str, Any | None]:
    try:
        if isinstance(raw_message, bytes):
            raw_message = raw_message.decode("utf-8", errors="replace")
        return "VALID_JSON", json.loads(raw_message)
    except (json.JSONDecodeError, TypeError, UnicodeDecodeError):
        return "INVALID_JSON", None


def _tokens(value: Any) -> set[str]:
    if isinstance(value, dict):
        vals = []
        for k in ("type", "event", "method", "status", "action", "code"):
            if k in value:
                vals.append(str(value[k]).strip().lower())
        return {x for x in vals if x}
    if isinstance(value, str):
        return {value.strip().lower()}
    return set()


def classify_message(parsed: Any, raw_message: Any = "") -> str:
    tokens = _tokens(parsed)
    joined = " ".join(tokens)
    if any(x in tokens or x in joined for x in ERROR_WORDS):
        return "SUBSCRIPTION_ERROR"
    if any(x in tokens or x in joined for x in ACK_WORDS):
        return "SUBSCRIPTION_ACK"
    if any(x in tokens or x in joined for x in HEARTBEAT_WORDS):
        return "HEARTBEAT"
    if any(x in tokens or x in joined for x in CONNECTION_WORDS):
        return "CONNECTION_STATUS"
    if isinstance(parsed, dict):
        # A market-data classification requires at least one plausible data
        # field; it does not imply Mark/Funding semantics.
        keys = {normalized_key(k) for k in parsed}
        if keys & (EXACT_MARK_KEYS | POSSIBLE_MARK_KEYS |
                   EXACT_FUNDING_KEYS | POSSIBLE_FUNDING_KEYS):
            return "MARKET_DATA"
    return "UNKNOWN"


def _numeric_observation(value: Any) -> dict[str, Any]:
    result = {
        "value": value,
        "data_type": type(value).__name__,
        "numeric": False,
        "valid_positive": False,
        "invalid_reason": None,
    }
    if value is None:
        result["invalid_reason"] = "NULL"
        return result
    if isinstance(value, bool):
        result["invalid_reason"] = "BOOLEAN_NOT_NUMERIC"
        return result
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError):
        result["invalid_reason"] = "NOT_NUMERIC"
        return result
    if not math.isfinite(number):
        result["invalid_reason"] = "NON_FINITE"
        return result
    result["numeric"] = True
    result["valid_positive"] = number > 0
    if number == 0:
        result["invalid_reason"] = "ZERO"
    elif number < 0:
        result["invalid_reason"] = "NEGATIVE"
    return result


def inspect_fields(parsed: Any) -> list[dict[str, Any]]:
    found: list[dict[str, Any]] = []

    def walk(value: Any, path: str = "$", inherited_symbol: str | None = None):
        if isinstance(value, dict):
            symbol = value.get("symbol", value.get("s", inherited_symbol))
            symbol = str(symbol) if symbol is not None else None
            for key, child in value.items():
                key_norm = normalized_key(key)
                category = None
                match_type = None
                if key_norm in EXACT_MARK_KEYS:
                    category, match_type = "mark", "EXACT_MATCH"
                elif key_norm in POSSIBLE_MARK_KEYS:
                    category, match_type = "mark", "POSSIBLE_MATCH"
                elif key_norm in EXACT_FUNDING_KEYS:
                    category, match_type = "funding", "EXACT_MATCH"
                elif key_norm in POSSIBLE_FUNDING_KEYS:
                    category, match_type = "funding", "POSSIBLE_MATCH"

                if category:
                    observation = _numeric_observation(child)
                    found.append({
                        "category": category,
                        "match_type": match_type,
                        "json_path": f"{path}.{key}",
                        "original_field_name": str(key),
                        "symbol": symbol,
                        **observation,
                        "associated_funding_time": (
                            value.get("fundingTime", value.get("funding_time",
                            value.get("nextFundingTime", value.get("next_funding_time"))))
                            if category == "funding" else None
                        ),
                    })
                walk(child, f"{path}.{key}", symbol)
        elif isinstance(value, list):
            for i, child in enumerate(value):
                walk(child, f"{path}[{i}]", inherited_symbol)

    walk(parsed)
    return found


def subscription_signal(message_type: str) -> str | None:
    if message_type == "SUBSCRIPTION_ACK":
        return "SUCCESS"
    if message_type == "SUBSCRIPTION_ERROR":
        return "FAILED"
    return None


class Probe:
    def __init__(self, duration: int, output_root: Path = OUTPUT_ROOT,
                 reconnect_base: float = 1.0, reconnect_max: float = 20.0):
        self.duration = duration
        self.output_root = output_root
        self.reconnect_base = reconnect_base
        self.reconnect_max = reconnect_max
        self.run_id = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S") + "_" + uuid.uuid4().hex[:8]
        self.run_dir = output_root / f"run_{self.run_id}"
        self.run_dir.mkdir(parents=True, exist_ok=False)
        self.raw_path = self.run_dir / "market_information_raw.jsonl"
        self.report_path = self.run_dir / "probe_report.json"
        self.started_utc = utc_now()
        self.started_monotonic = time.monotonic()
        self.connection_attempts = 0
        self.reconnect_count = 0
        self.disconnect_count = 0
        self.messages_received = 0
        self.valid_json_messages = 0
        self.invalid_json_messages = 0
        self.message_counts = {k: 0 for k in (
            "SUBSCRIPTION_ACK", "SUBSCRIPTION_ERROR", "MARKET_DATA",
            "HEARTBEAT", "CONNECTION_STATUS", "UNKNOWN")}
        self.subscription_status = "UNKNOWN"
        self.errors: list[str] = []
        self.disconnects: list[dict[str, Any]] = []
        self.matches: list[dict[str, Any]] = []
        self.mark_message_ids: set[int] = set()
        self.funding_message_ids: set[int] = set()
        self.connection_id = 0
        self._stop = False

    def _record(self, record: dict[str, Any]):
        with self.raw_path.open("a", encoding="utf-8") as f:
            f.write(json.dumps(record, ensure_ascii=False, default=str) + "\n")

    async def run(self):
        deadline = self.started_monotonic + self.duration
        backoff = self.reconnect_base
        while not self._stop and time.monotonic() < deadline:
            self.connection_attempts += 1
            self.connection_id += 1
            connection_id = f"connection_{self.connection_id}"
            connected_at = None
            try:
                async with websockets.connect(
                    WS_URL, open_timeout=20, close_timeout=10,
                    ping_interval=20, ping_timeout=20, max_size=2**20
                ) as ws:
                    connected_at = time.monotonic()
                    if self.connection_attempts > 1:
                        self.reconnect_count += 1
                        self.disconnects[-1]["reconnected_utc"] = utc_now()
                        self.disconnects[-1]["downtime_seconds"] = round(
                            connected_at - self.disconnects[-1]["disconnected_monotonic"], 3
                        )
                    backoff = self.reconnect_base
                    # This is the documented plain-text channel identifier;
                    # no alternative subscribe syntax is attempted.
                    await ws.send(CHANNEL)
                    connection_deadline = min(deadline, time.monotonic() + max(0, deadline-time.monotonic()))
                    while not self._stop and time.monotonic() < connection_deadline:
                        try:
                            raw = await asyncio.wait_for(
                                ws.recv(), timeout=min(15, max(0.1, connection_deadline-time.monotonic()))
                            )
                        except asyncio.TimeoutError:
                            continue
                        self.messages_received += 1
                        index = self.messages_received
                        received = utc_now()
                        parse_status, parsed = parse_message(raw)
                        if parse_status == "VALID_JSON":
                            self.valid_json_messages += 1
                            message_type = classify_message(parsed, raw)
                            matches = inspect_fields(parsed)
                        else:
                            self.invalid_json_messages += 1
                            message_type = "UNKNOWN"
                            matches = []
                        self.message_counts[message_type] += 1
                        signal = subscription_signal(message_type)
                        if signal == "SUCCESS":
                            self.subscription_status = "SUCCESS"
                        elif signal == "FAILED":
                            self.subscription_status = "FAILED"
                        if message_type == "MARKET_DATA":
                            if any(x["category"] == "mark" for x in matches):
                                self.mark_message_ids.add(index)
                            if any(x["category"] == "funding" for x in matches):
                                self.funding_message_ids.add(index)
                        self.matches.extend(matches)
                        self._record({
                            "run_id": self.run_id,
                            "message_index": index,
                            "received_utc": received,
                            "channel": CHANNEL,
                            "connection_id": connection_id,
                            "message_type": message_type,
                            "raw_message": raw.decode("utf-8", "replace") if isinstance(raw, bytes) else raw,
                            "parsed_json": parsed,
                            "parse_status": parse_status,
                        })
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.errors.append(f"{type(exc).__name__}: {exc}")
            if time.monotonic() < deadline and not self._stop:
                self.disconnect_count += 1
                disconnected_mono = time.monotonic()
                self.disconnects.append({
                    "connection_id": connection_id,
                    "disconnected_utc": utc_now(),
                    "disconnected_monotonic": disconnected_mono,
                    "reconnected_utc": None,
                    "downtime_seconds": None,
                })
                await asyncio.sleep(min(backoff, max(0, deadline-time.monotonic())))
                backoff = min(backoff * 2, self.reconnect_max)
        return self.report()

    def report(self) -> dict[str, Any]:
        elapsed = round(time.monotonic() - self.started_monotonic, 3)
        exact_mark = [m for m in self.matches if m["category"] == "mark" and m["match_type"] == "EXACT_MATCH"]
        possible_mark = [m for m in self.matches if m["category"] == "mark" and m["match_type"] == "POSSIBLE_MATCH"]
        exact_funding = [m for m in self.matches if m["category"] == "funding" and m["match_type"] == "EXACT_MATCH"]
        possible_funding = [m for m in self.matches if m["category"] == "funding" and m["match_type"] == "POSSIBLE_MATCH"]
        valid_mark = [m for m in self.matches if m["category"] == "mark" and m["valid_positive"]]
        invalid_mark = [m for m in self.matches if m["category"] == "mark" and not m["valid_positive"]]
        valid_funding = [m for m in self.matches if m["category"] == "funding" and m["valid_positive"]]
        invalid_funding = [m for m in self.matches if m["category"] == "funding" and not m["valid_positive"]]
        if self.connection_attempts == 0 or (self.connection_attempts == 1 and self.errors and self.messages_received == 0):
            conclusion = "CONNECTION_FAILED"
        elif self.messages_received == 0:
            conclusion = "NO_MESSAGES_RECEIVED"
        elif self.subscription_status != "SUCCESS":
            conclusion = "SUBSCRIPTION_NOT_CONFIRMED"
        elif not self.matches:
            conclusion = "NO_RELEVANT_FIELDS_IN_RECEIVED_MESSAGES"
        else:
            conclusion = "INSUFFICIENT_EVIDENCE"
        result = {
            "run_id": self.run_id,
            "channel": CHANNEL,
            "websocket_url": WS_URL,
            "mode": "READ_ONLY",
            "api_key_used": False,
            "trading_or_orders_enabled": False,
            "started_utc": self.started_utc,
            "finished_utc": utc_now(),
            "elapsed_seconds": elapsed,
            "connection_attempts": self.connection_attempts,
            "reconnect_count": self.reconnect_count,
            "disconnect_count": self.disconnect_count,
            "disconnects": self.disconnects,
            "subscription_status": self.subscription_status,
            "messages_received": self.messages_received,
            "valid_json_messages": self.valid_json_messages,
            "invalid_json_messages": self.invalid_json_messages,
            "heartbeat_messages": self.message_counts["HEARTBEAT"],
            "market_data_messages": self.message_counts["MARKET_DATA"],
            "unknown_messages": self.message_counts["UNKNOWN"],
            "message_type_counts": self.message_counts,
            "messages_with_mark_fields": len(self.mark_message_ids),
            "messages_with_funding_fields": len(self.funding_message_ids),
            "exact_mark_matches": exact_mark,
            "possible_mark_matches": possible_mark,
            "exact_funding_matches": exact_funding,
            "possible_funding_matches": possible_funding,
            "valid_numeric_mark_values": valid_mark,
            "invalid_mark_values": invalid_mark,
            "valid_numeric_funding_values": valid_funding,
            "invalid_funding_values": invalid_funding,
            "errors": self.errors,
            "conclusion": conclusion,
            "interpretation": "Field-name matches are diagnostic clues only; they do not establish official exchange meaning.",
        }
        self.report_path.write_text(json.dumps(result, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
        return result


async def async_main(duration: int):
    probe = Probe(duration)
    report = await probe.run()
    print(json.dumps({
        "run_id": report["run_id"],
        "subscription_status": report["subscription_status"],
        "messages_received": report["messages_received"],
        "conclusion": report["conclusion"],
        "report": str(probe.report_path),
        "raw": str(probe.raw_path),
    }, ensure_ascii=False, indent=2))


def main():
    parser = argparse.ArgumentParser(description="Read-only Tabdeal market-information probe")
    parser.add_argument("--duration", type=int, default=DEFAULT_DURATION_SECONDS)
    args = parser.parse_args()
    if args.duration <= 0:
        parser.error("--duration must be positive")
    asyncio.run(async_main(args.duration))


if __name__ == "__main__":
    main()
