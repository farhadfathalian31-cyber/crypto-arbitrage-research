#!/usr/bin/env python3
"""
Tabdeal Futures public connectivity and order-book research.
READ ONLY: public GET requests only. No API key, authentication, orders,
leverage changes, transfers, account endpoints, or trading actions.

Endpoints are based on the official Tabdeal Python SDK:
https://github.com/Tabdeal-Exchange/tabdeal-python/blob/master/tabdeal/future.py
Public read base: https://api1.tabdeal.org/r/fapi/
"""
from __future__ import annotations

import hashlib
import json
import math
import os
import statistics
import time
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

BASE_URL = "https://api1.tabdeal.org/r/fapi/v1"
IP_URL = "https://ipinfo.io/json"
DURATION_SECONDS = 300
INTERVAL_SECONDS = 30
DEPTH_LIMIT = 50
MAX_SYMBOLS = 3
PREFERRED_SYMBOLS = ("BTCUSDT", "ETHUSDT")
TIMEOUT_SECONDS = 15
OUTPUT_DIR = Path("tabdeal_futures_test_results")
USER_AGENT = "Tabdeal-Futures-ReadOnly-Research/1.0"

def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()

def parse_timestamp(value: Any) -> dict[str, Any]:
    """Parse numeric seconds/ms or ISO-8601; never invent a timestamp."""
    if value is None:
        return {"raw": None, "unix_ms": None, "iso_utc": None, "valid": None}
    try:
        if isinstance(value, bool):
            raise ValueError("boolean is not a timestamp")
        if isinstance(value, (int, float)) or (
            isinstance(value, str) and value.strip().replace(".", "", 1).isdigit()
        ):
            number = float(value)
            if not math.isfinite(number) or number <= 0:
                raise ValueError("numeric timestamp must be positive and finite")
            # Epoch seconds are currently ~1e9; milliseconds ~1e12.
            unix_ms = int(number if number >= 100_000_000_000 else number * 1000)
            dt = datetime.fromtimestamp(unix_ms / 1000, tz=timezone.utc)
        elif isinstance(value, str):
            raw = value.strip()
            if raw.endswith("Z"):
                raw = raw[:-1] + "+00:00"
            dt = datetime.fromisoformat(raw)
            if dt.tzinfo is None:
                raise ValueError("ISO timestamp has no timezone")
            unix_ms = int(dt.timestamp() * 1000)
        else:
            raise ValueError("unsupported timestamp type")
        return {
            "raw": value,
            "unix_ms": unix_ms,
            "iso_utc": dt.astimezone(timezone.utc).isoformat(),
            "valid": True,
        }
    except (ValueError, TypeError, OverflowError, OSError) as exc:
        return {"raw": value, "unix_ms": None, "iso_utc": None,
                "valid": False, "error": str(exc)}

def find_timestamps(obj: Any, path: str = "$") -> list[dict[str, Any]]:
    """Collect only explicit timestamp-like fields found in the payload."""
    found: list[dict[str, Any]] = []
    keys = {"timestamp", "time", "eventtime", "transacttime", "e", "t"}
    if isinstance(obj, dict):
        for key, value in obj.items():
            if str(key).lower() in keys and not isinstance(value, (dict, list)):
                found.append({"path": f"{path}.{key}", **parse_timestamp(value)})
            elif isinstance(value, (dict, list)):
                found.extend(find_timestamps(value, f"{path}.{key}"))
    elif isinstance(obj, list):
        for index, value in enumerate(obj):
            if isinstance(value, (dict, list)):
                found.extend(find_timestamps(value, f"{path}[{index}]"))
    return found

def http_get(url: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
    full_url = url + (("?" + urlencode(params)) if params else "")
    request = Request(full_url, headers={
        "Accept": "application/json",
        "User-Agent": USER_AGENT,
    }, method="GET")
    started = time.perf_counter()
    try:
        with urlopen(request, timeout=TIMEOUT_SECONDS) as response:
            body = response.read()
            elapsed = round((time.perf_counter() - started) * 1000, 2)
            text = body.decode("utf-8", errors="replace")
            try:
                payload = json.loads(text)
                json_valid = True
            except json.JSONDecodeError:
                payload, json_valid = None, False
            return {
                "url": full_url, "method": "GET", "status": response.status,
                "latency_ms": elapsed, "headers": dict(response.headers.items()),
                "body_bytes": len(body), "json_valid": json_valid,
                "payload": payload, "body_text": None if json_valid else text[:8192],
                "error": None,
            }
    except HTTPError as exc:
        body = exc.read(8192).decode("utf-8", errors="replace")
        return {
            "url": full_url, "method": "GET", "status": exc.code,
            "latency_ms": round((time.perf_counter() - started) * 1000, 2),
            "headers": dict(exc.headers.items()) if exc.headers else {},
            "body_bytes": len(body.encode()), "json_valid": False,
            "payload": None, "body_text": body, "error": f"HTTPError: {exc}",
        }
    except (URLError, TimeoutError, OSError) as exc:
        return {
            "url": full_url, "method": "GET", "status": None,
            "latency_ms": round((time.perf_counter() - started) * 1000, 2),
            "headers": {}, "body_bytes": 0, "json_valid": False,
            "payload": None, "body_text": None,
            "error": f"{type(exc).__name__}: {exc}",
        }

def append_jsonl(path: Path, record: dict[str, Any]) -> None:
    with path.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(record, ensure_ascii=False, separators=(",", ":")) + "\n")

def get_market_list(payload: Any) -> list[dict[str, Any]]:
    if isinstance(payload, list):
        return [item for item in payload if isinstance(item, dict)]
    if isinstance(payload, dict):
        for key in ("symbols", "markets", "data"):
            value = payload.get(key)
            if isinstance(value, list):
                return [item for item in value if isinstance(item, dict)]
            if isinstance(value, dict):
                nested = value.get("symbols") or value.get("markets")
                if isinstance(nested, list):
                    return [item for item in nested if isinstance(item, dict)]
    return []

def select_contracts(markets: list[dict[str, Any]]) -> list[str]:
    active_usdt: list[str] = []
    for market in markets:
        symbol = market.get("symbol")
        quote = str(market.get("quoteAsset", market.get("quoteCurrency", ""))).upper()
        status = str(market.get("status", "")).upper()
        if isinstance(symbol, str) and symbol and quote == "USDT":
            if not status or status in {"TRADING", "ENABLED", "ACTIVE"}:
                active_usdt.append(symbol.upper())
    ordered: list[str] = []
    for preferred in PREFERRED_SYMBOLS:
        if preferred in active_usdt:
            ordered.append(preferred)
    for symbol in active_usdt:
        if symbol not in ordered:
            ordered.append(symbol)
        if len(ordered) >= MAX_SYMBOLS:
            break
    return ordered[:MAX_SYMBOLS]

def positive_decimal(value: Any) -> Decimal | None:
    try:
        number = Decimal(str(value))
        return number if number.is_finite() and number > 0 else None
    except (InvalidOperation, ValueError, TypeError):
        return None

def validate_orderbook(payload: Any) -> dict[str, Any]:
    if not isinstance(payload, dict):
        return {"valid": False, "reason": "response is not a JSON object"}
    bids, asks = payload.get("bids"), payload.get("asks")
    if not isinstance(bids, list) or not isinstance(asks, list):
        return {"valid": False, "reason": "missing bids/asks arrays"}
    parsed_bids, parsed_asks = [], []
    for side, target in ((bids, parsed_bids), (asks, parsed_asks)):
        for level in side:
            if not isinstance(level, (list, tuple)) or len(level) < 2:
                return {"valid": False, "reason": "malformed price/quantity level"}
            price, qty = positive_decimal(level[0]), positive_decimal(level[1])
            if price is None or qty is None:
                return {"valid": False, "reason": "non-positive or invalid price/quantity"}
            target.append((price, qty))
    if not parsed_bids or not parsed_asks:
        return {"valid": False, "reason": "empty bids or asks",
                "bid_levels": len(parsed_bids), "ask_levels": len(parsed_asks)}
    bid_prices = [x[0] for x in parsed_bids]
    ask_prices = [x[0] for x in parsed_asks]
    sorted_bids = all(a >= b for a, b in zip(bid_prices, bid_prices[1:]))
    sorted_asks = all(a <= b for a, b in zip(ask_prices, ask_prices[1:]))
    best_bid, best_ask = bid_prices[0], ask_prices[0]
    return {
        "valid": sorted_bids and sorted_asks and best_bid < best_ask,
        "bid_levels": len(parsed_bids), "ask_levels": len(parsed_asks),
        "best_bid": str(best_bid), "best_ask": str(best_ask),
        "spread_abs": str(best_ask - best_bid),
        "spread_pct": float((best_ask - best_bid) / best_ask * 100),
        "bids_descending": sorted_bids, "asks_ascending": sorted_asks,
        "reason": None if sorted_bids and sorted_asks and best_bid < best_ask
                  else "book ordering invalid or crossed",
    }

def main() -> int:
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S_%fZ")
    raw_path = OUTPUT_DIR / f"tabdeal_futures_connectivity_{stamp}.jsonl"
    summary_path = OUTPUT_DIR / f"tabdeal_futures_summary_{stamp}.json"
    started_epoch = time.monotonic()
    started_utc = utc_now()
    summary: dict[str, Any] = {
        "mode": "READ_ONLY_PUBLIC_GET_ONLY",
        "trading_disabled": True, "api_key_used": False,
        "start_utc": started_utc, "duration_seconds": DURATION_SECONDS,
        "interval_seconds": INTERVAL_SECONDS, "depth_limit": DEPTH_LIMIT,
        "max_symbols": MAX_SYMBOLS, "raw_log": str(raw_path),
        "summary_file": str(summary_path),
        "egress_ip": None, "market": {}, "selected_symbols": [],
        "ping": {"requests": 0, "successes": 0, "latencies_ms": [], "statuses": {}},
        "server_time": None, "depth": {"requests": 0, "successes": 0,
        "statuses": {}, "observations": []},
    }
    print("TABDEAL FUTURES PUBLIC API CONNECTIVITY TEST")
    print("MODE: READ ONLY | PUBLIC GET ONLY | TRADING DISABLED | API KEY NOT USED")
    print(f"START UTC: {started_utc}")
    print(f"DURATION: {DURATION_SECONDS}s | INTERVAL: {INTERVAL_SECONDS}s")
    print("Endpoints: GET /ping, /time, /exchangeInfo, /depth")
    print(f"Raw output: {raw_path}")

    ip_result = http_get(IP_URL)
    ip_payload = ip_result.get("payload") or {}
    summary["egress_ip"] = {
        "status": ip_result["status"], "ip": ip_payload.get("ip"),
        "country": ip_payload.get("country"),
        "org": ip_payload.get("org"), "error": ip_result["error"],
    }
    append_jsonl(raw_path, {"kind": "egress_ip_lookup", **ip_result})
    print(f"EGRESS IP: status={ip_result['status']} ip={ip_payload.get('ip')} country={ip_payload.get('country')}")

    info = http_get(f"{BASE_URL}/exchangeInfo")
    append_jsonl(raw_path, {"kind": "exchangeInfo", **info})
    markets = get_market_list(info.get("payload")) if info["status"] == 200 else []
    symbols = select_contracts(markets)
    summary["market"] = {
        "http_status": info["status"], "latency_ms": info["latency_ms"],
        "error": info["error"], "payload_type": type(info.get("payload")).__name__,
        "markets_count": len(markets),
        "first_market_keys": list(markets[0].keys()) if markets else [],
        "quote_asset_counts": {},
        "selected_symbols": symbols,
        "selection_note": "Up to three active USDT-quoted contracts; BTCUSDT/ETHUSDT preferred when present.",
    }
    for market in markets:
        quote = str(market.get("quoteAsset", market.get("quoteCurrency", "UNKNOWN"))).upper()
        counts = summary["market"]["quote_asset_counts"]
        counts[quote] = counts.get(quote, 0) + 1
    summary["selected_symbols"] = symbols
    print(f"EXCHANGE INFO: http={info['status']} contracts={len(markets)} selected={symbols}")

    time_result = http_get(f"{BASE_URL}/time")
    append_jsonl(raw_path, {"kind": "server_time", **time_result})
    summary["server_time"] = {
        "http_status": time_result["status"], "latency_ms": time_result["latency_ms"],
        "payload": time_result.get("payload"),
        "timestamps": find_timestamps(time_result.get("payload")),
        "error": time_result["error"],
    }

    round_number = 0
    while time.monotonic() - started_epoch < DURATION_SECONDS and round_number < 11:
        round_number += 1
        ping = http_get(f"{BASE_URL}/ping")
        append_jsonl(raw_path, {"kind": "ping", "round": round_number, **ping})
        pstats = summary["ping"]
        pstats["requests"] += 1
        code = str(ping["status"])
        pstats["statuses"][code] = pstats["statuses"].get(code, 0) + 1
        if ping["status"] is not None and 200 <= ping["status"] < 300:
            pstats["successes"] += 1
            pstats["latencies_ms"].append(ping["latency_ms"])

        round_books = []
        for symbol in symbols:
            depth = http_get(f"{BASE_URL}/depth", {"symbol": symbol, "limit": DEPTH_LIMIT})
            append_jsonl(raw_path, {"kind": "depth", "round": round_number,
                                    "symbol": symbol, **depth})
            dstats = summary["depth"]
            dstats["requests"] += 1
            dcode = str(depth["status"])
            dstats["statuses"][dcode] = dstats["statuses"].get(dcode, 0) + 1
            if depth["status"] is not None and 200 <= depth["status"] < 300:
                dstats["successes"] += 1
            validation = validate_orderbook(depth.get("payload")) if depth["status"] == 200 else {
                "valid": False, "reason": "HTTP request unsuccessful"}
            observation = {
                "round": round_number, "symbol": symbol, "http_status": depth["status"],
                "latency_ms": depth["latency_ms"], "book": validation,
                "timestamps": find_timestamps(depth.get("payload")),
                "error": depth["error"],
            }
            dstats["observations"].append(observation)
            round_books.append(f"{symbol}:{depth['status']}/{validation.get('valid')}")
        print(f"Round {round_number:02d}/11 | ping={ping['status']} | " +
              (" ".join(round_books) if round_books else "no USDT contracts discovered"))

        elapsed = time.monotonic() - started_epoch
        if round_number < 11 and elapsed < DURATION_SECONDS:
            time.sleep(min(INTERVAL_SECONDS, max(0, DURATION_SECONDS - elapsed)))

    latencies = summary["ping"]["latencies_ms"]
    summary["ping"]["latency_ms_min_success"] = min(latencies) if latencies else None
    summary["ping"]["latency_ms_median_success"] = statistics.median(latencies) if latencies else None
    summary["ping"]["latency_ms_max_success"] = max(latencies) if latencies else None
    del summary["ping"]["latencies_ms"]

    observations = summary["depth"]["observations"]
    summary["depth"]["valid_observations"] = sum(
        1 for item in observations if item["book"].get("valid"))
    summary["depth"]["invalid_observations"] = len(observations) - summary["depth"]["valid_observations"]
    fingerprints: dict[str, set[str]] = {}
    for item in observations:
        # Hash only the returned book arrays; identical snapshots do not prove stale data.
        raw_record = item["book"]
        if raw_record.get("best_bid") and raw_record.get("best_ask"):
            fingerprint = hashlib.sha256(
                f"{raw_record['best_bid']}|{raw_record['best_ask']}|{raw_record.get('bid_levels')}|{raw_record.get('ask_levels')}".encode()
            ).hexdigest()
            fingerprints.setdefault(item["symbol"], set()).add(fingerprint)
    summary["depth"]["unique_top_of_book_fingerprints"] = {
        key: len(value) for key, value in fingerprints.items()
    }
    summary["depth"]["freshness_note"] = (
        "REST depth may not expose an event timestamp. Missing timestamp is N/A, not zero. "
        "Repeated identical top-of-book values do not prove a stale feed. A separate public "
        "WebSocket test is required to assess live update cadence."
    )
    summary["complete"] = True
    summary["end_utc"] = utc_now()
    summary["elapsed_seconds"] = round(time.monotonic() - started_epoch, 2)
    summary["request_policy"] = {
        "tabdeal_get_only": True, "api_key": False, "authentication": False,
        "post_put_patch_delete": False, "order_or_position_actions": False,
        "max_rounds": 11, "retries": 0,
    }
    with summary_path.open("x", encoding="utf-8") as handle:
        json.dump(summary, handle, ensure_ascii=False, indent=2)
    print("SUMMARY:")
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    print(f"SUMMARY FILE: {summary_path}")
    print(f"RAW LOG: {raw_path}")
    return 0

if __name__ == "__main__":
    raise SystemExit(main())
