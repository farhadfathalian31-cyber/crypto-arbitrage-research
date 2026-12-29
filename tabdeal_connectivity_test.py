#!/usr/bin/env python3
"""Five-minute, read-only public Tabdeal Spot API connectivity diagnostic."""
from __future__ import annotations

import hashlib
import ipaddress
import json
import statistics
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

BASE_URL = "https://api1.tabdeal.org/r/api/v1"
IP_LOOKUP_URL = "https://ipinfo.io/json"
INTERVAL_SECONDS = 30
DURATION_SECONDS = 300
REQUEST_TIMEOUT_SECONDS = 10
USER_AGENT = "Tabdeal-Public-API-Diagnostic/1.0 (read-only)"
MAX_RESPONSE_BYTES = 2_000_000
DEPTH_LIMIT = 50
OUT_DIR = Path("tabdeal_test_results")


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def read_response_body(response: Any, limit: int = MAX_RESPONSE_BYTES) -> tuple[bytes, bool]:
    raw = response.read(limit + 1)
    return raw[:limit], len(raw) > limit


def safe_request(url: str, label: str) -> dict[str, Any]:
    req = urllib.request.Request(
        url,
        headers={"Accept": "application/json", "User-Agent": USER_AGENT},
        method="GET",
    )
    started = time.monotonic()
    result: dict[str, Any] = {
        "label": label, "url": url, "time_utc": utc_now(),
        "http_status": None, "latency_ms": None, "error": None,
        "headers": {}, "content_type": None, "body_bytes": None,
        "body_truncated": False, "json_valid": False, "response": None,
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
            result["error"] = f"Response exceeded {MAX_RESPONSE_BYTES} bytes; truncated"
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
        "http_status": result["http_status"], "latency_ms": result["latency_ms"],
        "ip": ip_value if valid_ip else None,
        "country": payload.get("country") if isinstance(payload, dict) and valid_ip else None,
        "org": payload.get("org") if isinstance(payload, dict) and valid_ip else None,
        "error": result["error"], "response_headers": result["headers"],
        "note": "Best-effort third-party egress lookup; unavailable does not prove the source IP is unknown.",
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
    if isinstance(level, (list, tuple)) and len(level) >= 2:
        return positive_number(level[0]), positive_number(level[1])
    if isinstance(level, dict):
        return positive_number(level.get("price")), positive_number(
            level.get("qty", level.get("quantity", level.get("amount")))
        )
    return None, None


FIAT_QUOTES = {"IRT", "IRR", "TMN", "TOMAN", "RIAL"}


def _norm_symbol(value: Any) -> str:
    return "".join(ch for ch in str(value or "").upper() if ch.isalnum())


def discover_usdt_irt(payload: Any) -> dict[str, Any]:
    result: dict[str, Any] = {
        "valid": False, "symbol": None, "status": None, "markets_count": 0, "error": None,
        "payload_type": type(payload).__name__,
        "first_market_keys": [], "quote_asset_counts": {}, "usdt_related_markets": [],
        "all_symbols": [],
    }
    markets = payload
    if isinstance(payload, dict):
        result["payload_top_level_keys"] = [str(k)[:60] for k in list(payload.keys())[:30]]
        for key in ("symbols", "markets", "data", "result"):
            if isinstance(payload.get(key), list):
                markets = payload[key]
                result["markets_list_key"] = key
                break
    if not isinstance(markets, list):
        result["error"] = "exchangeInfo response does not contain a JSON array of markets"
        return result
    result["markets_count"] = len(markets)
    dict_markets = [m for m in markets if isinstance(m, dict)]
    if dict_markets:
        result["first_market_keys"] = [str(k)[:60] for k in list(dict_markets[0].keys())[:40]]
    quote_counts: dict[str, int] = {}
    matches = []
    for market in dict_markets:
        base = str(market.get("baseAsset", market.get("base", ""))).upper()
        quote = str(market.get("quoteAsset", market.get("quote", ""))).upper()
        names = {_norm_symbol(market.get(k)) for k in ("symbol", "tabdealSymbol", "name") if market.get(k)}
        if quote:
            quote_counts[quote] = quote_counts.get(quote, 0) + 1
        label = market.get("symbol") or market.get("tabdealSymbol") or market.get("name")
        if label is not None and len(result["all_symbols"]) < 3000:
            result["all_symbols"].append(str(label)[:40])
        is_usdt_related = base == "USDT" or any("USDT" in n for n in names)
        if is_usdt_related and len(result["usdt_related_markets"]) < 40:
            result["usdt_related_markets"].append({
                k: market.get(k) for k in ("symbol", "tabdealSymbol", "baseAsset", "quoteAsset", "status")
                if k in market
            })
        strict = (base == "USDT" and quote in FIAT_QUOTES) or any(
            n in {"USDT" + q for q in FIAT_QUOTES} for n in names
        )
        if strict:
            matches.append(market)
    result["quote_asset_counts"] = dict(sorted(quote_counts.items(), key=lambda kv: -kv[1])[:20])
    if not matches:
        result["error"] = "USDT/IRT market not found in public exchangeInfo response"
        return result
    chosen = next((m for m in matches if str(m.get("status", "")).upper() == "TRADING"), matches[0])
    result.update({
        "valid": True,
        "symbol": chosen.get("symbol") or chosen.get("tabdealSymbol"),
        "status": chosen.get("status"),
        "base_asset": chosen.get("baseAsset"),
        "quote_asset": chosen.get("quoteAsset"),
        "is_spot_trading_allowed": chosen.get("isSpotTradingAllowed"),
        "matching_markets_count": len(matches),
    })
    return result


def parse_timestamp(value: Any) -> dict[str, Any]:
    """Parse epoch seconds/milliseconds or ISO-8601; never guess ambiguous units."""
    parsed: dict[str, Any] = {
        "raw": value, "valid": False, "format": None,
        "epoch_seconds": None, "utc_iso": None, "age_seconds": None,
        "error": None,
    }
    if value is None:
        parsed["error"] = "timestamp_not_present"
        return parsed
    dt = None
    try:
        if isinstance(value, bool):
            raise ValueError("boolean_is_not_timestamp")
        if isinstance(value, (int, float)):
            number = float(value)
            if not (number > 0 and number < float("inf")):
                raise ValueError("numeric_timestamp_out_of_range")
            # Contemporary epoch seconds are ~1e9; milliseconds are ~1e12.
            if number >= 100_000_000_000:
                epoch = number / 1000.0
                parsed["format"] = "epoch_milliseconds"
            elif number >= 1_000_000_000:
                epoch = number
                parsed["format"] = "epoch_seconds"
            else:
                raise ValueError("numeric_timestamp_unit_ambiguous_or_out_of_range")
            dt = datetime.fromtimestamp(epoch, tz=timezone.utc)
        elif isinstance(value, str):
            text = value.strip()
            if not text:
                raise ValueError("empty_timestamp")
            # Numeric strings are accepted using the same seconds/ms thresholds.
            try:
                numeric = float(text)
            except ValueError:
                numeric = None
            if numeric is not None:
                return parse_timestamp(numeric)
            iso_text = text[:-1] + "+00:00" if text.endswith(("Z", "z")) else text
            dt = datetime.fromisoformat(iso_text)
            if dt.tzinfo is None:
                raise ValueError("iso_timestamp_missing_timezone")
            dt = dt.astimezone(timezone.utc)
            parsed["format"] = "iso8601"
        else:
            raise ValueError(f"unsupported_timestamp_type:{type(value).__name__}")
        epoch = dt.timestamp()
        parsed.update({
            "valid": True,
            "epoch_seconds": round(epoch, 3),
            "utc_iso": dt.isoformat().replace("+00:00", "Z"),
            "age_seconds": round(datetime.now(timezone.utc).timestamp() - epoch, 3),
        })
    except (ValueError, OverflowError, OSError) as exc:
        parsed["error"] = str(exc)[:160]
    return parsed


def depth_symbol_params(symbol: str) -> dict[str, str]:
    """Match the official Tabdeal SDK parameter rule for discovered symbols."""
    if "_" in symbol:
        return {"tabdealSymbol": symbol}
    return {"symbol": symbol}


def inspect_orderbook(payload: Any) -> dict[str, Any]:
    info: dict[str, Any] = {
        "valid": False, "bid_levels": 0, "ask_levels": 0,
        "best_bid": None, "best_ask": None, "spread": None,
        "timestamp": None, "timestamp_parsed": None, "timestamp_age_seconds": None,
        "timestamp_note": "If the response supplies a timestamp, numeric epoch seconds/milliseconds and ISO-8601 with timezone are parsed. If absent, it remains N/A; no timestamp is fabricated.",
        "errors": [],
    }
    if not isinstance(payload, dict):
        info["errors"].append("Orderbook response is not a JSON object")
        return info
    bids, asks = payload.get("bids"), payload.get("asks")
    if not isinstance(bids, list):
        info["errors"].append("bids is not a list")
        bids = []
    if not isinstance(asks, list):
        info["errors"].append("asks is not a list")
        asks = []
    info["bid_levels"], info["ask_levels"] = len(bids), len(asks)
    if not bids:
        info["errors"].append("bids is empty")
    if not asks:
        info["errors"].append("asks is empty")
    parsed_bids = [parse_level(x) for x in bids]
    parsed_asks = [parse_level(x) for x in asks]
    if any(p is None or q is None for p, q in parsed_bids + parsed_asks):
        info["errors"].append("One or more levels have invalid/non-positive price or quantity")
    bid_prices = [p for p, _ in parsed_bids if p is not None]
    ask_prices = [p for p, _ in parsed_asks if p is not None]
    if len(bid_prices) > 1 and any(a < b for a, b in zip(bid_prices, bid_prices[1:])):
        info["errors"].append("Bids are not sorted descending")
    if len(ask_prices) > 1 and any(a > b for a, b in zip(ask_prices, ask_prices[1:])):
        info["errors"].append("Asks are not sorted ascending")
    best_bid = bid_prices[0] if bid_prices else None
    best_ask = ask_prices[0] if ask_prices else None
    if best_bid is not None and best_ask is not None and best_bid >= best_ask:
        info["errors"].append("Orderbook is crossed or locked (best_bid >= best_ask)")
    info["best_bid"], info["best_ask"] = best_bid, best_ask
    info["spread"] = round(best_ask - best_bid, 12) if best_bid is not None and best_ask is not None else None
    timestamp_value = next((payload[k] for k in ("timestamp", "E", "lastUpdateTime", "updateTime", "time") if payload.get(k) is not None), None)
    info["timestamp"] = timestamp_value
    info["timestamp_parsed"] = parse_timestamp(timestamp_value)
    info["timestamp_age_seconds"] = info["timestamp_parsed"].get("age_seconds")
    info["valid"] = not info["errors"]
    return info


def write_json(path: Path, obj: Any) -> None:
    with path.open("x", encoding="utf-8") as fh:
        fh.write(json.dumps(obj, ensure_ascii=False, indent=2, default=str) + "\n")


def endpoint_stats(rows: list[dict[str, Any]]) -> dict[str, Any]:
    statuses: dict[str, int] = {}
    for row in rows:
        label = str(row.get("http_status")) if row.get("http_status") is not None else "NO_STATUS"
        statuses[label] = statuses.get(label, 0) + 1
    successful = [
        row["latency_ms"] for row in rows
        if isinstance(row.get("http_status"), int) and 200 <= row["http_status"] < 300
        and isinstance(row.get("latency_ms"), (int, float))
    ]
    return {
        "requests": len(rows), "http_status_counts": statuses,
        "successful_http_count": len(successful),
        "latency_ms_min_success": min(successful) if successful else None,
        "latency_ms_median_success": statistics.median(successful) if successful else None,
        "latency_ms_max_success": max(successful) if successful else None,
        "errors": [r["error"] for r in rows if r.get("error")][:10],
    }


def main() -> int:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S_%fZ")
    raw_path = OUT_DIR / f"tabdeal_connectivity_{run_id}.jsonl"
    summary_path = OUT_DIR / f"tabdeal_connectivity_summary_{run_id}.json"
    started_wall, started_mono = utc_now(), time.monotonic()
    records: list[dict[str, Any]] = []

    print("TABDEAL PUBLIC SPOT API CONNECTIVITY TEST")
    print("MODE: READ ONLY | PUBLIC GET ONLY | TRADING DISABLED | API KEY NOT USED")
    print(f"START UTC: {started_wall}")
    print(f"DURATION: {DURATION_SECONDS}s | INTERVAL: {INTERVAL_SECONDS}s")
    print("Endpoints: GET /r/api/v1/ping, /exchangeInfo, /depth (symbol parameter discovered from exchangeInfo)")
    print("Egress IP lookup: best effort via ipinfo.io")
    print("No retries; 11 rounds maximum; 23 Tabdeal GET requests maximum (1 exchangeInfo + 11 ping + 11 depth).")

    egress = get_egress_ip()
    print(f"EGRESS IP LOOKUP: status={egress['http_status']} ip={egress['ip']} country={egress['country']}")

    exchange_info = safe_request(BASE_URL + "/exchangeInfo", "exchange_info")
    market = discover_usdt_irt(exchange_info["response"]) if exchange_info["json_valid"] and not exchange_info["body_truncated"] else {
        "valid": False, "symbol": None, "status": None, "markets_count": None,
        "error": exchange_info.get("error") or "exchangeInfo response unavailable or truncated",
    }
    print(f"MARKET DISCOVERY: http={exchange_info['http_status']} symbol={market.get('symbol')} status={market.get('status')}")

    try:
        with raw_path.open("x", encoding="utf-8") as log:
            for index in range(DURATION_SECONDS // INTERVAL_SECONDS + 1):
                target = started_mono + index * INTERVAL_SECONDS
                delay = target - time.monotonic()
                if delay > 0:
                    time.sleep(delay)
                ping = safe_request(BASE_URL + "/ping", "ping")
                depth = None
                inspection = None
                if market.get("valid") and market.get("symbol"):
                    symbol = str(market["symbol"])
                    query = urllib.parse.urlencode({**depth_symbol_params(symbol), "limit": DEPTH_LIMIT})
                    depth = safe_request(BASE_URL + "/depth?" + query, "depth")
                    if depth["json_valid"] and not depth["body_truncated"]:
                        inspection = inspect_orderbook(depth["response"])
                record = {
                    "round": index + 1, "time_utc": utc_now(),
                    "ping": ping, "depth": depth, "orderbook_inspection": inspection,
                }
                records.append(record)
                log.write(json.dumps(record, ensure_ascii=False, default=str) + "\n")
                log.flush()
                print(
                    f"Round {index + 1:02d}/11 | ping={ping['http_status']} "
                    f"depth={depth['http_status'] if depth else 'SKIPPED'} "
                    f"book_valid={inspection['valid'] if inspection else None} "
                    f"levels={inspection['bid_levels'] if inspection else None}/{inspection['ask_levels'] if inspection else None} "
                    f"latency_ms={depth['latency_ms'] if depth else None}",
                    flush=True,
                )
    except KeyboardInterrupt:
        print("INTERRUPTED: writing an incomplete summary.")

    ping_rows = [r["ping"] for r in records]
    depth_rows = [r["depth"] for r in records if r.get("depth") is not None]
    inspections = [r["orderbook_inspection"] for r in records if r.get("orderbook_inspection")]
    fingerprints = []
    for r in records:
        d = r.get("depth") or {}
        body = d.get("response")
        if isinstance(body, dict):
            canonical = json.dumps(body, sort_keys=True, separators=(",", ":"))
            fingerprints.append(hashlib.sha256(canonical.encode()).hexdigest())
    unique_snapshots = len(set(fingerprints))
    summary = {
        "version": "1.2",
        "mode": "READ_ONLY_PUBLIC_GET",
        "trading_enabled": False,
        "api_key_used": False,
        "started_utc": started_wall,
        "finished_utc": utc_now(),
        "elapsed_seconds": round(time.monotonic() - started_mono, 2),
        "complete": len(records) == (DURATION_SECONDS // INTERVAL_SECONDS + 1),
        "rounds_completed": len(records),
        "egress_ip_lookup": egress,
        "market_discovery": {"http_status": exchange_info["http_status"], "latency_ms": exchange_info["latency_ms"], "error": exchange_info["error"], **market},
        "ping": endpoint_stats(ping_rows),
        "depth": endpoint_stats(depth_rows),
        "orderbook_validation": {
            "observations": len(inspections),
            "valid_observations": sum(bool(x["valid"]) for x in inspections),
            "invalid_observations": sum(not bool(x["valid"]) for x in inspections),
            "unique_snapshots": unique_snapshots,
            "identical_snapshot_observations": len(fingerprints) - unique_snapshots,
            "markets": inspections,
            "freshness_limitation": "The official REST depth response example does not include an event timestamp. Repeated snapshot changes are reported, but an unchanged book alone does not prove a stale feed. The official public WebSocket depth stream (2-second updates with event timestamp E) is not tested in this REST-only run.",
        },
        "limitations": [
            "Only public Spot GET endpoints are used. No API key, account endpoint, private data, order, trade, wallet, deposit, or withdrawal operation is called.",
            "Any timestamp present in a REST depth response is parsed as epoch seconds, epoch milliseconds, or timezone-qualified ISO-8601. Missing timestamps remain N/A; naive ISO timestamps are rejected as ambiguous.",
            f"Depth request asks for {DEPTH_LIMIT} levels; the exchange may return fewer.",
            "Rate limit was not confirmed from the reviewed documentation; the test uses a 30-second interval and no retries.",
            "GitHub Actions measures GitHub runner egress, not a future VPS IP; runner egress can change between runs.",
            "Egress IP/country depend on a third-party lookup and may be unavailable or approximate.",
        ],
        "raw_file": raw_path.name,
    }
    write_json(summary_path, summary)
    print("SUMMARY:")
    print(json.dumps({
        "complete": summary["complete"], "rounds_completed": summary["rounds_completed"],
        "market": {k: (v[:15] if k == "usdt_related_markets" else v)
                   for k, v in summary["market_discovery"].items() if k != "all_symbols"},
        "ping": summary["ping"],
        "depth": summary["depth"], "orderbook_validation": summary["orderbook_validation"],
    }, ensure_ascii=False, indent=2))
    print(f"SUMMARY FILE: {summary_path}")
    print(f"RAW LOG: {raw_path}")
    return 0 if records else 1


if __name__ == "__main__":
    raise SystemExit(main())
