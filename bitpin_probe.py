
#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
Bitpin public REST connectivity probe.
Read-only only. No API key, no account access, no trading.
"""

import json
import sys
from datetime import datetime, timezone
from pathlib import Path

import requests

BASE_URL = "https://api.bitpin.org"
SYMBOL = "USDT_IRT"
TIMEOUT = 20

REPORT_FILE = Path("bitpin_probe.json")


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def find_market(obj):
    """Find USDT/IRT in the public markets response."""
    if isinstance(obj, dict):
        for key in ("symbol", "code", "name", "market", "trading_pair"):
            value = obj.get(key)
            if isinstance(value, str):
                normalized = value.upper().replace("/", "_").replace("-", "_")
                if normalized in ("USDT_IRT", "USDTIRT"):
                    return obj

        for value in obj.values():
            result = find_market(value)
            if result is not None:
                return result

    elif isinstance(obj, list):
        for value in obj:
            result = find_market(value)
            if result is not None:
                return result

    return None


def find_orderbook(obj):
    """Find a dictionary containing both bids and asks."""
    if isinstance(obj, dict):
        if "bids" in obj and "asks" in obj:
            return obj

        for value in obj.values():
            result = find_orderbook(value)
            if result is not None:
                return result

    elif isinstance(obj, list):
        for value in obj:
            result = find_orderbook(value)
            if result is not None:
                return result

    return None


def extract_timestamp(obj):
    """Return a timestamp only if the API explicitly provides one."""
    if isinstance(obj, dict):
        for key in (
            "timestamp",
            "updated_at",
            "update_time",
            "datetime",
            "time",
            "ts",
        ):
            if key in obj:
                return {key: obj[key]}

        for value in obj.values():
            result = extract_timestamp(value)
            if result is not None:
                return result

    elif isinstance(obj, list):
        for value in obj:
            result = extract_timestamp(value)
            if result is not None:
                return result

    return None


def main():
    report = {
        "started_at_utc": utc_now(),
        "exchange": "Bitpin",
        "mode": "public_read_only",
        "symbol": SYMBOL,
        "trading_enabled": False,
        "api_key_used": False,
        "markets_http_status": None,
        "orderbook_http_status": None,
        "market_found": False,
        "orderbook_found": False,
        "exchange_timestamp": None,
        "success": False,
        "error": None,
    }

    session = requests.Session()
    session.headers.update({
        "User-Agent": "CryptoArbitrageResearch-BitpinProbe/1.0",
        "Accept": "application/json",
    })

    try:
        print("BITPIN PUBLIC REST PROBE")
        print("MODE: READ ONLY")
        print("TRADING: DISABLED")
        print("API KEY: NOT USED")
        print("TIME UTC:", report["started_at_utc"])

        # 1. Public markets list
        markets_url = f"{BASE_URL}/api/v1/mkt/markets/"
        print("\nGET", markets_url)

        markets_response = session.get(
            markets_url,
            timeout=TIMEOUT,
        )
        report["markets_http_status"] = markets_response.status_code
        print("MARKETS HTTP STATUS:", markets_response.status_code)
        markets_response.raise_for_status()

        markets_data = markets_response.json()
        market = find_market(markets_data)

        if market is None:
            raise RuntimeError(
                "USDT/IRT was not found in the public markets response. "
                "No symbol substitution will be attempted."
            )

        report["market_found"] = True
        report["market_details"] = market
        print("USDT/IRT MARKET: FOUND")

        # 2. Public order book
        orderbook_url = (
            f"{BASE_URL}/api/v1/mth/orderbook/{SYMBOL}/"
        )
        print("\nGET", orderbook_url)

        book_response = session.get(
            orderbook_url,
            params={"limit": 5},
            timeout=TIMEOUT,
        )
        report["orderbook_http_status"] = book_response.status_code
        print("ORDERBOOK HTTP STATUS:", book_response.status_code)
        book_response.raise_for_status()

        orderbook_data = book_response.json()
        book = find_orderbook(orderbook_data)

        if book is None:
            raise RuntimeError(
                "Order-book response did not contain bids and asks."
            )

        bids = book.get("bids") or []
        asks = book.get("asks") or []

        if not bids or not asks:
            raise RuntimeError(
                "Order book returned an empty bids or asks side."
            )

        report["orderbook_found"] = True
        report["bids_count"] = len(bids)
        report["asks_count"] = len(asks)
        report["top_bids"] = bids[:5]
        report["top_asks"] = asks[:5]

        # Do not assume local receive time proves exchange freshness.
        report["exchange_timestamp"] = extract_timestamp(orderbook_data)
        report["received_at_utc"] = utc_now()

        print("ORDER BOOK: FOUND")
        print("BIDS RECEIVED:", len(bids))
        print("ASKS RECEIVED:", len(asks))
        print("TOP BID:", bids[0])
        print("TOP ASK:", asks[0])
        print("EXCHANGE TIMESTAMP:", report["exchange_timestamp"])

        if report["exchange_timestamp"] is None:
            print(
                "WARNING: No explicit exchange timestamp detected. "
                "Freshness is NOT verified by this probe."
            )

        report["success"] = True
        print("\nRESULT: REST CONNECTIVITY SUCCESS")

    except Exception as exc:
        report["error"] = f"{type(exc).__name__}: {exc}"
        print("\nRESULT: REST CONNECTIVITY FAILED")
        print("ERROR:", report["error"])

    finally:
        report["finished_at_utc"] = utc_now()
        REPORT_FILE.write_text(
            json.dumps(report, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
        print("\nREPORT SAVED:", REPORT_FILE)

        session.close()

    return 0 if report["success"] else 1


if __name__ == "__main__":
    sys.exit(main())
