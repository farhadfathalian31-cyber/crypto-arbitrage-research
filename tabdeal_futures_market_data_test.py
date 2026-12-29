#!/usr/bin/env python3
"""
Tabdeal Futures public market-data probe.
READ ONLY: public GET + unauthenticated public WebSocket subscription only.
No API key, no account endpoints, no order/position/transfer operations.

Verified source basis:
- Official SDK Future.exchange_info(): GET /fapi/v1/exchangeInfo
- Official SDK FutureWebsocketClient base:
  wss://api1.tabdeal.org/special_margin/stream/
- Official SDK SpotWebsocketClient.market_order_book() subscription format:
  <symbol>@depth@2000ms
The official SDK uses the special_margin WebSocket base URL and subscribes with <symbol>@depth@2000ms. This diagnostic normalizes the Futures symbol spelling to match the SDK examples.
"""

from __future__ import annotations

import json
import os
import sys
import threading
import time
from datetime import datetime, timezone
from typing import Any

import requests

BASE_URL = "https://api1.tabdeal.org"
EXCHANGE_INFO_URL = f"{BASE_URL}/fapi/v1/exchangeInfo"
WS_URL = "wss://api1.tabdeal.org/special_margin/stream/"
DEFAULT_SYMBOLS = ["BTC_USDT", "ETH_USDT", "XRP_USDT"]
WS_SECONDS = int(os.getenv("WS_SECONDS", "45"))
CONNECT_TIMEOUT = 12
READ_TIMEOUT = 8
USER_AGENT = "Tabdeal-Futures-Public-Market-Data-Probe/1.0"


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def emit(event: str, **fields: Any) -> None:
    print(json.dumps({"time_utc": utc_now(), "event": event, **fields},
                     ensure_ascii=False, default=str), flush=True)


def safe_float(value: Any) -> float | None:
    try:
        result = float(value)
        return result if result > 0 else None
    except (TypeError, ValueError):
        return None


def fetch_exchange_info() -> tuple[dict[str, Any] | None, list[str]]:
    headers = {"User-Agent": USER_AGENT, "Accept": "application/json"}
    started = time.perf_counter()
    try:
        response = requests.get(
            EXCHANGE_INFO_URL,
            headers=headers,
            timeout=(CONNECT_TIMEOUT, READ_TIMEOUT),
        )
        elapsed_ms = round((time.perf_counter() - started) * 1000, 2)
        emit("exchange_info_http", status=response.status_code,
             latency_ms=elapsed_ms,
             content_type=response.headers.get("Content-Type"),
             server=response.headers.get("Server"),
             bytes=len(response.content))
        response.raise_for_status()
        payload = response.json()
        if not isinstance(payload, dict):
            raise ValueError("exchangeInfo response is not a JSON object")

        rows = payload.get("symbols")
        if not isinstance(rows, list):
            raise ValueError("exchangeInfo has no symbols array")

        valid_symbols: list[str] = []
        for row in rows:
            if not isinstance(row, dict):
                continue
            symbol = row.get("symbol")
            quote = row.get("quoteAsset")
            if isinstance(symbol, str) and quote == "USDT":
                valid_symbols.append(symbol)

        emit("exchange_info_parsed", total_contracts=len(rows),
             usdt_contracts=len(valid_symbols),
             sample_symbols=valid_symbols[:10])
        return payload, valid_symbols
    except Exception as exc:
        emit("exchange_info_error", error=repr(exc))
        return None, []


def parse_book(message: dict[str, Any]) -> tuple[float | None, float | None, int, int]:
    # Futures book messages are expected to expose bids/asks as arrays.
    bids = message.get("b") or message.get("bids") or []
    asks = message.get("a") or message.get("asks") or []
    bid = ask = None
    try:
        if bids:
            bid = safe_float(bids[0][0])
        if asks:
            ask = safe_float(asks[0][0])
    except (TypeError, IndexError):
        pass
    return bid, ask, len(bids) if isinstance(bids, list) else 0, len(asks) if isinstance(asks, list) else 0


def run_websocket(symbols: list[str]) -> dict[str, Any]:
    try:
        import websocket  # websocket-client
    except ImportError:
        emit("websocket_dependency_missing",
             hint="Install websocket-client==1.8.0")
        return {"connected": False, "messages": 0, "error": "missing websocket-client"}

    state: dict[str, Any] = {
        "connected": False, "messages": 0, "valid_books": 0,
        "symbols": {s: {"messages": 0, "distinct_top": set(),
                        "last_bid": None, "last_ask": None,
                        "last_spread": None} for s in symbols},
        "errors": [],
    }

    def on_open(ws: Any) -> None:
        state["connected"] = True
        params = [symbol.replace("_", "") + "@depth@2000ms" for symbol in symbols]
        ws.send(json.dumps({"method": "SUBSCRIBE", "id": 1, "params": params}))
        emit("websocket_subscribe_sent", url=WS_URL, streams=params)

    def on_message(ws: Any, raw: str) -> None:
        state["messages"] += 1
        try:
            payload = json.loads(raw)
        except Exception:
            emit("websocket_non_json_message", preview=raw[:300])
            return

        if isinstance(payload, dict) and ("result" in payload or "id" in payload) and not (
            "b" in payload or "bids" in payload
        ):
            emit("websocket_control_message", payload=payload)
            return

        # Handle either a direct stream event or a combined-stream envelope.
        data = payload.get("data", payload) if isinstance(payload, dict) else {}
        stream_name = payload.get("stream", "") if isinstance(payload, dict) else ""
        if not isinstance(data, dict):
            return

        symbol = data.get("s") or data.get("symbol")
        if not symbol and isinstance(stream_name, str):
            symbol = stream_name.split("@", 1)[0]
        if symbol not in state["symbols"]:
            normalized = str(symbol).replace("_", "")
            symbol = next(
                (known for known in state["symbols"] if known.replace("_", "") == normalized),
                None,
            )
        if symbol not in state["symbols"]:
            # Do not guess a symbol from message ordering.
            return

        bid, ask, bid_count, ask_count = parse_book(data)
        if bid is None or ask is None or bid > ask:
            emit("websocket_book_invalid", symbol=symbol,
                 bid=bid, ask=ask, bid_levels=bid_count, ask_levels=ask_count)
            return

        item = state["symbols"][symbol]
        item["messages"] += 1
        item["last_bid"], item["last_ask"] = bid, ask
        item["last_spread"] = ask - bid
        item["distinct_top"].add((bid, ask))
        state["valid_books"] += 1
        emit("websocket_book", symbol=symbol, best_bid=bid, best_ask=ask,
             spread=ask - bid, bid_levels=bid_count, ask_levels=ask_count,
             event_time=data.get("E"))

    def on_error(ws: Any, error: Any) -> None:
        state["errors"].append(str(error))
        emit("websocket_error", error=str(error))

    def on_close(ws: Any, status: Any, message: Any) -> None:
        emit("websocket_closed", status=status, message=message)

    ws = websocket.WebSocketApp(
        WS_URL, on_open=on_open, on_message=on_message,
        on_error=on_error, on_close=on_close,
        header=[f"User-Agent: {USER_AGENT}"],
    )
    emit("websocket_start", duration_seconds=WS_SECONDS,
         symbols=symbols, authenticated=False)
    def runner() -> None:
        try:
            ws.run_forever(ping_interval=20, ping_timeout=8,
                           skip_utf8_validation=True)
        except Exception as exc:
            state["errors"].append(repr(exc))
            emit("websocket_run_error", error=repr(exc))

    worker = threading.Thread(target=runner, name="tabdeal-public-ws", daemon=True)
    worker.start()
    worker.join(WS_SECONDS)
    if worker.is_alive():
        emit("websocket_duration_complete", duration_seconds=WS_SECONDS)
        ws.close()
        worker.join(timeout=5)

    summary = {
        "connected": state["connected"],
        "messages": state["messages"],
        "valid_books": state["valid_books"],
        "symbols": {
            symbol: {
                "messages": item["messages"],
                "distinct_top_of_book": len(item["distinct_top"]),
                "last_bid": item["last_bid"],
                "last_ask": item["last_ask"],
                "last_spread": item["last_spread"],
            }
            for symbol, item in state["symbols"].items()
        },
        "errors": state["errors"][:10],
    }
    return summary


def main() -> int:
    started = time.time()
    emit("test_start", mode="READ_ONLY", trading_enabled=False,
         api_key_used=False, post_put_patch_delete_used=False,
         websocket_seconds=WS_SECONDS)

    if WS_SECONDS < 10 or WS_SECONDS > 300:
        emit("configuration_error",
             message="WS_SECONDS must be between 10 and 300")
        return 2

    _, available = fetch_exchange_info()
    if not available:
        emit("test_summary", success=False,
             reason="Could not retrieve/parse official Futures exchangeInfo",
             duration_seconds=round(time.time() - started, 2))
        return 1

    requested = [s.strip().upper() for s in
                 os.getenv("SYMBOLS", ",".join(DEFAULT_SYMBOLS)).split(",")
                 if s.strip()]
    symbols = [s for s in requested if s in available][:5]
    if not symbols:
        symbols = available[:3]
    emit("symbols_selected", symbols=symbols,
         requested_symbols=requested,
         selection_note="Only symbols returned by official exchangeInfo are used")

    ws_summary = run_websocket(symbols)
    success = ws_summary["connected"] and ws_summary["valid_books"] > 0
    emit("test_summary", success=success,
         mode="READ_ONLY", trading_enabled=False, api_key_used=False,
         rest_endpoints_tested=["GET /fapi/v1/exchangeInfo"],
         websocket_endpoint=WS_URL,
         websocket=ws_summary,
         unsupported_or_unverified=[
             "Kline/OHLCV endpoint not tested: no verified official public endpoint",
             "Mark Price endpoint not tested: no verified official public endpoint",
             "Funding Rate endpoint not tested: no verified official public endpoint",
             "Public trade ticker endpoint not tested: no verified official channel",
         ],
         duration_seconds=round(time.time() - started, 2))
    return 0 if success else 1


if __name__ == "__main__":
    sys.exit(main())
