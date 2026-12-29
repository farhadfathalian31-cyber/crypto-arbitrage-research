#!/usr/bin/env python3
"""Read-only Exir public API connectivity test. No API key, login, or trading."""
from __future__ import annotations

import ipaddress
import json
import statistics
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

BASE_URL = "https://api.exir.io/v2"
IP_LOOKUP_URL = "https://ipinfo.io/json"
INTERVAL_SECONDS = 30
DURATION_SECONDS = 300
REQUEST_TIMEOUT_SECONDS = 10
USER_AGENT = "Exir-Public-API-Diagnostic/1.1 (read-only)"
MAX_RESPONSE_BYTES = 2_000_000
OUT_DIR = Path("exir_test_results")


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def read_response_body(response: Any, limit: int = MAX_RESPONSE_BYTES) -> tuple[bytes, bool]:
    """Read at most limit+1 bytes so truncation is detectable."""
    raw = response.read(limit + 1)
    truncated = len(raw) > limit
    return raw[:limit], truncated


def safe_request(url: str, label: str) -> dict[str, Any]:
    req = urllib.request.Request(
        url,
        headers={"Accept": "application/json", "User-Agent": USER_AGENT},
        method="GET",
    )
    started = time.monotonic()
    result: dict[str, Any] = {
        "label": label,
        "url": url,
        "time_utc": utc_now(),
        "http_status": None,
        "latency_ms": None,
        "error": None,
        "headers": {},
        "content_type": None,
        "body_bytes": None,
        "body_truncated": False,
        "json_valid": False,
        "response": None,
    }
    try:
        with urllib.request.urlopen(req, timeout=REQUEST_TIMEOUT_SECONDS) as response:
            raw, truncated = read_response_body(response)
            result["http_status"] = response.status
            result["headers"] = {str(k): str(v) for k, v in response.headers.items()}
            result["content_type"] = response.headers.get("Content-Type")
            result["body_bytes"] = len(raw)
            result["body_truncated"] = truncated
        result["latency_ms"] = round((time.monotonic() - started) * 1000, 2)
        if truncated:
            result["error"] = f"Response body exceeded {MAX_RESPONSE_BYTES} bytes; truncated before JSON parsing"
        else:
            try:
                result["response"] = json.loads(raw.decode("utf-8"))
                result["json_valid"] = True
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                result["error"] = f"Invalid JSON: {type(exc).__name__}"
    except urllib.error.HTTPError as exc:
        raw, truncated = read_response_body(exc)
        result["http_status"] = exc.code
        result["headers"] = {str(k): str(v) for k, v in exc.headers.items()} if exc.headers else {}
        result["content_type"] = exc.headers.get("Content-Type") if exc.headers else None
        result["body_bytes"] = len(raw)
        result["body_truncated"] = truncated
        result["latency_ms"] = round((time.monotonic() - started) * 1000, 2)
        result["error"] = f"HTTP {exc.code}: {raw.decode('utf-8', 'replace')[:500]}"
    except Exception as exc:
        result["latency_ms"] = round((time.monotonic() - started) * 1000, 2)
        result["error"] = f"{type(exc).__name__}: {str(exc)[:300]}"
    return result


def get_egress_ip() -> dict[str, Any]:
    """Best-effort public egress IP and approximate country lookup."""
    result = safe_request(IP_LOOKUP_URL, "egress_ip_lookup")
    payload = result.get("response")
    ip_value = payload.get("ip") if isinstance(payload, dict) else None
    valid_ip = False
    if isinstance(ip_value, str):
        try:
            ipaddress.ip_address(ip_value)
            valid_ip = True
        except ValueError:
            pass
    return {
        "http_status": result["http_status"],
        "latency_ms": result["latency_ms"],
        "ip": ip_value if valid_ip else None,
        "country": payload.get("country") if isinstance(payload, dict) and valid_ip else None,
        "org": payload.get("org") if isinstance(payload, dict) and valid_ip else None,
        "error": result["error"],
        "response_headers": result["headers"],
        "note": "IP/country are best-effort third-party lookup results; unavailable does not mean the request IP is unknown to the service.",
    }


def positive_number(value: Any) -> float | None:
    if isinstance(value, bool) or value is None:
        return None
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    if number <= 0 or number != number or number in (float("inf"), float("-inf")):
        return None
    return number


def parse_level(level: Any) -> tuple[float | None, float | None]:
    """Accept common [price, amount] or {'price':..., 'amount':...} level formats."""
    if isinstance(level, (list, tuple)) and len(level) >= 2:
        return positive_number(level[0]), positive_number(level[1])
    if isinstance(level, dict):
        return positive_number(level.get("price")), positive_number(
            level.get("amount", level.get("quantity", level.get("volume")))
        )
    return None, None


def inspect_orderbooks(payload: Any, now_epoch: float | None = None) -> dict[str, Any]:
    info: dict[str, Any] = {
        "top_level_type": type(payload).__name__,
        "top_level_keys": [str(k)[:100] for k in payload.keys()] if isinstance(payload, dict) else [],
        "market_count": 0,
        "markets": [],
        "usdt_irt_candidates": [],
        "note": "Symbols are discovered from the API response; no market name is assumed.",
    }
    if not isinstance(payload, dict):
        info["validation_error"] = "Top-level orderbook response is not a JSON object"
        return info

    now_epoch = now_epoch if now_epoch is not None else time.time()
    for symbol, book in payload.items():
        if not isinstance(book, dict):
            info["markets"].append({"symbol": str(symbol), "valid": False, "errors": ["Market value is not an object"]})
            continue

        bids = book.get("bids")
        asks = book.get("asks")
        errors: list[str] = []
        bid_levels = bids if isinstance(bids, list) else []
        ask_levels = asks if isinstance(asks, list) else []
        if not isinstance(bids, list):
            errors.append("bids is not a list")
        if not isinstance(asks, list):
            errors.append("asks is not a list")
        if not bid_levels:
            errors.append("bids is empty")
        if not ask_levels:
            errors.append("asks is empty")

        parsed_bids = [parse_level(x) for x in bid_levels]
        parsed_asks = [parse_level(x) for x in ask_levels]
        if any(price is None or amount is None for price, amount in parsed_bids + parsed_asks):
            errors.append("One or more levels have invalid/non-positive price or amount")

        valid_bid_prices = [x[0] for x in parsed_bids if x[0] is not None]
        valid_ask_prices = [x[0] for x in parsed_asks if x[0] is not None]
        if len(valid_bid_prices) > 1 and any(a < b for a, b in zip(valid_bid_prices, valid_bid_prices[1:])):
            errors.append("Bids are not sorted descending")
        if len(valid_ask_prices) > 1 and any(a > b for a, b in zip(valid_ask_prices, valid_ask_prices[1:])):
            errors.append("Asks are not sorted ascending")

        best_bid = valid_bid_prices[0] if valid_bid_prices else None
        best_ask = valid_ask_prices[0] if valid_ask_prices else None
        if best_bid is not None and best_ask is not None and best_bid >= best_ask:
            errors.append("Orderbook is crossed or locked (best_bid >= best_ask)")

        timestamp = book.get("timestamp")
        timestamp_epoch = positive_number(timestamp)
        timestamp_age_seconds = None
        timestamp_fresh = None
        if timestamp_epoch is None:
            errors.append("Timestamp missing or not a positive numeric epoch")
        else:
            # Support epoch seconds and milliseconds.
            if timestamp_epoch > 10_000_000_000:
                timestamp_epoch /= 1000.0
            timestamp_age_seconds = round(now_epoch - timestamp_epoch, 2)
            timestamp_fresh = -60 <= timestamp_age_seconds <= 300
            if not timestamp_fresh:
                errors.append("Timestamp is stale or unexpectedly in the future")

        item = {
            "symbol": str(symbol),
            "bid_levels": len(bid_levels),
            "ask_levels": len(ask_levels),
            "best_bid": best_bid,
            "best_ask": best_ask,
            "spread": round(best_ask - best_bid, 12) if best_bid is not None and best_ask is not None else None,
            "timestamp": timestamp,
            "timestamp_age_seconds": timestamp_age_seconds,
            "timestamp_fresh": timestamp_fresh,
            "valid": not errors,
            "errors": errors,
        }
        info["markets"].append(item)

        normalized = str(symbol).lower().replace("/", "-").replace("_", "-")
        if "usdt" in normalized and any(token in normalized for token in ("irt", "toman", "irr")):
            info["usdt_irt_candidates"].append(str(symbol))

    info["market_count"] = len(info["markets"])
    info["valid_market_count"] = sum(bool(x.get("valid")) for x in info["markets"])
    return info


def write_json(path: Path, obj: Any) -> None:
    path.write_text(json.dumps(obj, ensure_ascii=False, indent=2, default=str) + "\n", encoding="utf-8")


def endpoint_stats(rows: list[dict[str, Any]]) -> dict[str, Any]:
    statuses: dict[str, int] = {}
    for row in rows:
        label = str(row.get("http_status")) if row.get("http_status") is not None else "NO_STATUS"
        statuses[label] = statuses.get(label, 0) + 1

    # Latency median includes only completed successful HTTP responses (2xx).
    successful_latencies = [
        row["latency_ms"] for row in rows
        if isinstance(row.get("http_status"), int)
        and 200 <= row["http_status"] < 300
        and isinstance(row.get("latency_ms"), (int, float))
    ]
    return {
        "requests": len(rows),
        "http_status_counts": statuses,
        "successful_http_count": len(successful_latencies),
        "latency_ms_min_success": min(successful_latencies) if successful_latencies else None,
        "latency_ms_median_success": statistics.median(successful_latencies) if successful_latencies else None,
        "latency_ms_max_success": max(successful_latencies) if successful_latencies else None,
        "errors": [x["error"] for x in rows if x.get("error")][:10],
    }


def main() -> int:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S_%fZ")
    jsonl_path = OUT_DIR / f"exir_connectivity_{run_id}.jsonl"
    summary_path = OUT_DIR / f"exir_connectivity_summary_{run_id}.json"
    started_wall = utc_now()
    started_mono = time.monotonic()
    records: list[dict[str, Any]] = []

    print("EXIR PUBLIC API CONNECTIVITY TEST")
    print("MODE: READ ONLY | TRADING: DISABLED | API KEY: NOT USED")
    print(f"START UTC: {started_wall}")
    print(f"DURATION: {DURATION_SECONDS}s | INTERVAL: {INTERVAL_SECONDS}s")
    print("Endpoints: GET /v2/health and GET /v2/orderbooks")
    print("Egress IP lookup: best effort via ipinfo.io")
    print("No retries; 11 rounds maximum; 22 Exir GET requests maximum.")

    egress = get_egress_ip()
    print(f"EGRESS IP LOOKUP: status={egress['http_status']} ip={egress['ip']} country={egress['country']}")

    try:
        with jsonl_path.open("x", encoding="utf-8") as log:
            for index in range(DURATION_SECONDS // INTERVAL_SECONDS + 1):
                target = started_mono + index * INTERVAL_SECONDS
                delay = target - time.monotonic()
                if delay > 0:
                    time.sleep(delay)

                health = safe_request(BASE_URL + "/health", "health")
                orderbooks = safe_request(BASE_URL + "/orderbooks", "orderbooks")
                inspection = (
                    inspect_orderbooks(orderbooks["response"])
                    if orderbooks["json_valid"] and not orderbooks["body_truncated"] else None
                )
                record = {
                    "round": index + 1,
                    "time_utc": utc_now(),
                    "health": health,
                    "orderbooks": orderbooks,
                    "orderbook_inspection": inspection,
                }
                records.append(record)
                log.write(json.dumps(record, ensure_ascii=False, default=str) + "\n")
                log.flush()
                valid_count = inspection.get("valid_market_count") if inspection else None
                market_count = inspection.get("market_count") if inspection else None
                print(
                    f"Round {index + 1:02d}/11 | health={health['http_status']} "
                    f"orderbooks={orderbooks['http_status']} "
                    f"valid_markets={valid_count}/{market_count} "
                    f"latency_ms={orderbooks['latency_ms']}"
                )
    except KeyboardInterrupt:
        print("INTERRUPTED: creating incomplete summary.")

    health_rows = [r["health"] for r in records]
    orderbook_rows = [r["orderbooks"] for r in records]
    all_symbols: set[str] = set()
    candidates: set[str] = set()
    inspections: list[dict[str, Any]] = []
    for row in records:
        inspected = row.get("orderbook_inspection") or {}
        all_symbols.update(str(x) for x in inspected.get("top_level_keys", []))
        candidates.update(inspected.get("usdt_irt_candidates", []))
        inspections.extend(inspected.get("markets", []))

    summary = {
        "version": "1.1",
        "mode": "READ_ONLY",
        "trading_enabled": False,
        "api_key_used": False,
        "started_utc": started_wall,
        "finished_utc": utc_now(),
        "elapsed_seconds": round(time.monotonic() - started_mono, 2),
        "complete": len(records) == (DURATION_SECONDS // INTERVAL_SECONDS + 1),
        "rounds_completed": len(records),
        "egress_ip_lookup": egress,
        "health": endpoint_stats(health_rows),
        "orderbooks": endpoint_stats(orderbook_rows),
        "symbols_seen": sorted(all_symbols),
        "usdt_irt_symbol_candidates": sorted(candidates),
        "orderbook_validation_observations": inspections[:500],
        "limitations": [
            "The documented orderbook endpoint is expected to provide up to 10 bid and 10 ask levels.",
            "Rate limit is not specified in the reviewed documentation; this test uses a conservative 30-second interval and does not retry.",
            "GitHub Actions tests GitHub runner egress, not a future VPS IP; runner IP may change between runs.",
            "Egress IP/country depend on a third-party lookup and may be unavailable or approximate.",
            "Timestamp freshness assumes the API timestamp is Unix seconds or milliseconds.",
        ],
    }
    write_json(summary_path, summary)
    print(f"SUMMARY: {summary_path}")
    print(f"RAW LOG: {jsonl_path}")
    print(f"COMPLETE: {summary['complete']}")
    print(f"USDT/IRT CANDIDATES: {summary['usdt_irt_symbol_candidates']}")
    return 0 if records else 1


if __name__ == "__main__":
    raise SystemExit(main())
