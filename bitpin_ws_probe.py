```python
#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
Bitpin public WebSocket diagnostic.
Read-only market data only. No API key and no trading.
"""

import json
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

import websocket

WS_URL = "wss://centrifugo.bitpin.org/connection/websocket"
CHANNEL = "orderbook:USDT_IRT"
TEST_SECONDS = 120

REPORT_PATH = Path("bitpin_ws_probe.json")
LOG_PATH = Path("bitpin_ws_probe.jsonl")

report = {
    "exchange": "Bitpin",
    "mode": "public_read_only",
    "trading_enabled": False,
    "api_key_used": False,
    "url": WS_URL,
    "channel": CHANNEL,
    "started_at_utc": None,
    "finished_at_utc": None,
    "websocket_opened": False,
    "connect_acknowledged": False,
    "subscribed": False,
    "centrifugo_ping_interval": None,
    "centrifugo_pong_required": None,
    "application_ping_count": 0,
    "application_pong_sent_count": 0,
    "push_count": 0,
    "exchange_time_candidates": [],
    "sequence_candidates": [],
    "errors": [],
    "success": False,
}

log_file = None
started_monotonic = None
close_timer = None


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def write_log(event, data=None):
    record = {
        "received_at_utc": utc_now(),
        "event": event,
        "data": data,
    }
    log_file.write(json.dumps(record, ensure_ascii=False) + "\n")
    log_file.flush()


def find_candidates(obj, keys, output, path="$"):
    if isinstance(obj, dict):
        for key, value in obj.items():
            current_path = f"{path}.{key}"

            if key.lower() in keys:
                output.append({
                    "path": current_path,
                    "value": value,
                })

            find_candidates(value, keys, output, current_path)

    elif isinstance(obj, list):
        for index, value in enumerate(obj[:20]):
            find_candidates(value, keys, output, f"{path}[{index}]")


def on_open(ws):
    report["websocket_opened"] = True
    write_log("websocket_opened")

    print("WEBSOCKET: OPEN")
    print("SENDING CENTRIFUGO CONNECT")

    ws.send(json.dumps({
        "id": 1,
        "connect": {
            "name": "crypto-arbitrage-research",
            "version": "1.0",
        },
    }))


def on_message(ws, message):
    received_at = utc_now()

    try:
        payload = json.loads(message)
    except json.JSONDecodeError:
        write_log("non_json_message", message[:2000])
        return

    write_log("message", payload)

    if isinstance(payload, dict):

        # Centrifugo application-level ping:
        # An empty JSON object must be answered with an empty JSON object.
        if payload == {}:
            report["application_ping_count"] += 1

            try:
                ws.send("{}")
                report["application_pong_sent_count"] += 1

                write_log("centrifugo_ping_received", {
                    "ping_count": report["application_ping_count"],
                    "pong_sent": True,
                })

                print(
                    "CENTRIFUGO PING/PONG:",
                    report["application_pong_sent_count"],
                )

            except Exception as exc:
                detail = f"{type(exc).__name__}: {exc}"
                report["errors"].append({
                    "stage": "application_pong",
                    "detail": detail,
                })
                write_log("centrifugo_pong_error", detail)
                print("PONG ERROR:", detail)

            return

        if payload.get("id") == 1:
            if "error" in payload:
                report["errors"].append({
                    "stage": "connect",
                    "detail": payload["error"],
                })
                print("CONNECT ERROR:", payload["error"])
                ws.close()
                return

            if "connect" in payload:
                report["connect_acknowledged"] = True

                connect_data = payload.get("connect", {})
                if isinstance(connect_data, dict):
                    report["centrifugo_ping_interval"] = (
                        connect_data.get("ping")
                    )
                    report["centrifugo_pong_required"] = (
                        connect_data.get("pong")
                    )

                write_log("connect_acknowledged", connect_data)

                print("CENTRIFUGO CONNECT: ACKNOWLEDGED")
                print("SUBSCRIBING:", CHANNEL)

                ws.send(json.dumps({
                    "id": 2,
                    "subscribe": {
                        "channel": CHANNEL,
                    },
                }))
                return

        if payload.get("id") == 2:
            if "error" in payload:
                report["errors"].append({
                    "stage": "subscribe",
                    "detail": payload["error"],
                })
                print("SUBSCRIBE ERROR:", payload["error"])
                ws.close()
                return

            if "subscribe" in payload:
                report["subscribed"] = True
                write_log("subscription_acknowledged", payload["subscribe"])

                print("SUBSCRIPTION: ACKNOWLEDGED")
                return

        push = payload.get("push")

        if isinstance(push, dict):
            channel = push.get("channel")
            publication = push.get("pub", {})

            data = (
                publication.get("data")
                if isinstance(publication, dict)
                else None
            )

            if channel == CHANNEL:
                report["push_count"] += 1

                if isinstance(data, (dict, list)):
                    find_candidates(
                        data,
                        {
                            "timestamp",
                            "updated_at",
                            "update_time",
                            "datetime",
                            "time",
                            "ts",
                        },
                        report["exchange_time_candidates"],
                    )

                    find_candidates(
                        data,
                        {
                            "sequence",
                            "sequence_id",
                            "update_id",
                            "offset",
                            "version",
                        },
                        report["sequence_candidates"],
                    )

                print(
                    "ORDERBOOK PUSH:",
                    report["push_count"],
                    "RECEIVED:",
                    received_at,
                )

                if report["push_count"] <= 3:
                    print(
                        "MESSAGE SAMPLE:",
                        json.dumps(data, ensure_ascii=False)[:1500],
                    )


def on_error(ws, error):
    detail = str(error)

    report["errors"].append({
        "stage": "websocket",
        "detail": detail,
    })

    write_log("websocket_error", detail)
    print("WEBSOCKET ERROR:", detail)


def on_close(ws, status_code, message):
    close_data = {
        "status_code": status_code,
        "message": str(message) if message else None,
    }

    write_log("websocket_closed", close_data)
    print("WEBSOCKET CLOSED:", status_code, message)


def main():
    global log_file, started_monotonic, close_timer

    log_file = LOG_PATH.open("w", encoding="utf-8")

    report["started_at_utc"] = utc_now()
    started_monotonic = time.monotonic()

    print("BITPIN PUBLIC WEBSOCKET PROBE")
    print("MODE: READ ONLY")
    print("TRADING: DISABLED")
    print("API KEY: NOT USED")
    print("CHANNEL:", CHANNEL)
    print("TEST DURATION:", TEST_SECONDS, "seconds")
    print("TIME UTC:", report["started_at_utc"])

    app = websocket.WebSocketApp(
        WS_URL,
        on_open=on_open,
        on_message=on_message,
        on_error=on_error,
        on_close=on_close,
    )

    close_timer = threading.Timer(TEST_SECONDS, app.close)
    close_timer.daemon = True
    close_timer.start()

    try:
        app.run_forever(
            ping_interval=20,
            ping_timeout=10,
        )

    except Exception as exc:
        report["errors"].append({
            "stage": "run_forever",
            "detail": f"{type(exc).__name__}: {exc}",
        })
        print("RUN ERROR:", exc)

    finally:
        if close_timer:
            close_timer.cancel()

        report["finished_at_utc"] = utc_now()

        report["duration_seconds"] = round(
            time.monotonic() - started_monotonic,
            2,
        )

        report["success"] = (
            report["websocket_opened"]
            and report["connect_acknowledged"]
            and report["subscribed"]
        )

        report["freshness_verified"] = False

        report["note"] = (
            "Local receive time is not proof of exchange freshness. "
            "Timestamp or sequence candidates require protocol validation. "
            "No orderbook push during the observation window does not "
            "by itself prove subscription failure because Bitpin may "
            "publish orderbook updates only when the book changes."
        )

        REPORT_PATH.write_text(
            json.dumps(report, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )

        log_file.close()

    print("\nWEBSOCKET OPEN:", report["websocket_opened"])
    print("CONNECT ACK:", report["connect_acknowledged"])
    print("SUBSCRIBED:", report["subscribed"])

    print(
        "CENTRIFUGO PING INTERVAL:",
        report["centrifugo_ping_interval"],
    )
    print(
        "CENTRIFUGO PONG REQUIRED:",
        report["centrifugo_pong_required"],
    )

    print(
        "APPLICATION PINGS RECEIVED:",
        report["application_ping_count"],
    )
    print(
        "APPLICATION PONGS SENT:",
        report["application_pong_sent_count"],
    )

    print("ORDERBOOK PUSH COUNT:", report["push_count"])
    print("TIME CANDIDATES:", report["exchange_time_candidates"])
    print("SEQUENCE CANDIDATES:", report["sequence_candidates"])
    print("ERRORS:", report["errors"])
    print("FRESHNESS VERIFIED: NO")

    print(
        "RESULT:",
        "CONNECTION SUCCESS" if report["success"] else "FAILED",
    )

    print("REPORT SAVED:", REPORT_PATH)
    print("LOG SAVED:", LOG_PATH)

    return 0 if report["success"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
```
