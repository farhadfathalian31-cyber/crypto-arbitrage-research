#!/usr/bin/env python3
"""
Tabdeal Futures public Broadcast diagnostic.
READ ONLY. Uses only the officially documented unauthenticated Broadcast
WebSocket subscription. Captures raw messages without assuming trade schema.
No API key, REST private endpoints, orders, positions, leverage changes or transfers.
"""

from __future__ import annotations

import json
import os
import sys
import threading
import time
from datetime import datetime, timezone
from typing import Any

import websocket

WS_URL = "wss://api1.tabdeal.org/special_margin/broadcast/"
SYMBOLS = [
    item.strip().upper()
    for item in os.getenv("SYMBOLS", "BTC_USDT,ETH_USDT,XRP_USDT").split(",")
    if item.strip()
]
DURATION = int(os.getenv("WS_SECONDS", "60"))
MAX_PREVIEW = 1200


def now_utc() -> str:
    return datetime.now(timezone.utc).isoformat()


def emit(event: str, **fields: Any) -> None:
    print(json.dumps(
        {"time_utc": now_utc(), "event": event, **fields},
        ensure_ascii=False, default=str
    ), flush=True)


def run_symbol(symbol: str, results: dict[str, Any]) -> None:
    state = {
        "connected": False,
        "messages": 0,
        "json_messages": 0,
        "trade_objects": 0,
        "errors": [],
        "samples": [],
    }
    results[symbol] = state

    def on_open(ws: websocket.WebSocketApp) -> None:
        state["connected"] = True
        # Official docs specify a plain-text symbol, not a JSON SUBSCRIBE payload.
        ws.send(symbol)
        emit("broadcast_subscribed", symbol=symbol, sent_text=symbol,
             endpoint=WS_URL)

    def on_message(ws: websocket.WebSocketApp, raw: str) -> None:
        state["messages"] += 1
        parsed: Any = None
        is_json = False
        try:
            parsed = json.loads(raw)
            is_json = True
            state["json_messages"] += 1
        except Exception:
            pass

        if isinstance(parsed, dict) and "trade" in parsed:
            state["trade_objects"] += 1

        if len(state["samples"]) < 5:
            sample = raw[:MAX_PREVIEW]
            state["samples"].append(sample)
            emit("broadcast_message_sample", symbol=symbol,
                 message_number=state["messages"],
                 is_json=is_json, raw_preview=sample)
        else:
            emit("broadcast_message_received", symbol=symbol,
                 message_number=state["messages"], is_json=is_json)

    def on_error(ws: websocket.WebSocketApp, error: Any) -> None:
        state["errors"].append(str(error))
        emit("broadcast_error", symbol=symbol, error=str(error))

    def on_close(ws: websocket.WebSocketApp, status: Any, message: Any) -> None:
        emit("broadcast_closed", symbol=symbol, status=status, message=message)

    app = websocket.WebSocketApp(
        WS_URL,
        on_open=on_open,
        on_message=on_message,
        on_error=on_error,
        on_close=on_close,
        header=["User-Agent: Tabdeal-Futures-Broadcast-Probe/1.0"],
    )

    closer = threading.Timer(DURATION, app.close)
    closer.daemon = True
    closer.start()
    try:
        app.run_forever(ping_interval=20, ping_timeout=8)
    except Exception as exc:
        state["errors"].append(repr(exc))
        emit("broadcast_run_error", symbol=symbol, error=repr(exc))
    finally:
        closer.cancel()


def main() -> int:
    emit(
        "test_start",
        mode="READ_ONLY",
        trading_enabled=False,
        api_key_used=False,
        authenticated=False,
        endpoint=WS_URL,
        symbols=SYMBOLS,
        duration_seconds=DURATION,
    )

    if not SYMBOLS or DURATION < 10 or DURATION > 300:
        emit("configuration_error",
             message="Provide symbols and WS_SECONDS between 10 and 300")
        return 2

    results: dict[str, Any] = {}
    threads = [
        threading.Thread(target=run_symbol, args=(symbol, results), daemon=True)
        for symbol in SYMBOLS
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=DURATION + 15)

    for thread in threads:
        if thread.is_alive():
            emit("thread_timeout", thread_name=thread.name)

    total_messages = sum(item["messages"] for item in results.values())
    total_trades = sum(item["trade_objects"] for item in results.values())
    any_connected = any(item["connected"] for item in results.values())

    summary = {
        symbol: {
            "connected": item["connected"],
            "messages": item["messages"],
            "json_messages": item["json_messages"],
            "trade_objects": item["trade_objects"],
            "errors": item["errors"][:5],
            "raw_samples": item["samples"],
        }
        for symbol, item in results.items()
    }

    success = any_connected and total_messages > 0
    emit(
        "test_summary",
        success=success,
        mode="READ_ONLY",
        trading_enabled=False,
        api_key_used=False,
        total_messages=total_messages,
        total_trade_objects=total_trades,
        per_symbol=summary,
        next_step=(
            "Inspect real payload fields before implementing candle aggregation"
            if total_messages else
            "No public trade messages received; do not invent a candle schema"
        ),
    )
    return 0 if success else 1


if __name__ == "__main__":
    sys.exit(main())
