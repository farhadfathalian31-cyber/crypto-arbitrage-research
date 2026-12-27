#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Bitpin public REST + WebSocket diagnostic (standalone, read-only).

- Public market data only. GET for REST, public WebSocket subscriptions.
- No API key, no token, no login, no trading, no wallet, no signing.
- Channel names come from Bitpin's official SDK (github.com/bitpin-dev/bitpin-sdk):
    spec/bitpin.yaml  ->  ws.channels: orderbook:{symbol}, market:{symbol}
    docs/en/websocket.md: "Bitpin pushes only on change"; REST snapshot first, then WebSocket.
    ws/parse.py: orderbook push = {asks, bids, symbol, event_time (ISO-8601), event: "market_data"}
  The official docs site (docs.bitpin.ir) itself could not be read when this file was written.
- Nothing is guessed: a field that is missing is reported as missing.

Outputs (current directory):
  bitpin_ws_diagnostic.json   summary report
  bitpin_ws_diagnostic.jsonl  every raw REST body / WebSocket frame, unmodified, with receive time

Dependency: websocket-client (only needed for the live run; the same package the earlier probe used).
"""

import json
import hashlib
import statistics
import sys
import threading
import time
import urllib.request
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path

REST_BASE = "https://api.bitpin.org"
SYMBOL = "USDT_IRT"
REST_ORDERBOOK_PATH = "/api/v1/mth/orderbook/%s/" % SYMBOL
WS_URL = "wss://centrifugo.bitpin.org/connection/websocket"
CHANNEL_ORDERBOOK = "orderbook:%s" % SYMBOL
CHANNEL_MARKET = "market:%s" % SYMBOL
CHANNELS = [CHANNEL_ORDERBOOK, CHANNEL_MARKET]

# Defaults retain a short diagnostic run. CLI options can extend capture duration;
# the workflow runner must allow the requested runtime.
TEST_SECONDS = 180
RECOVERY_GAP_SECONDS = 5
RECOVERY_TEST_SECONDS = 60
REQUIRED_LEVELS = 5          # protocol v1.6 section 5: top five levels
MAX_AGE_SECONDS = 30.0       # protocol v1.6 section 3: order-book age <= 30 s
SKEW_TOLERANCE_SECONDS = 5.0  # protocol v1.6 section 3: event-time clock-skew guard
REST_WS_MAX_RECEIVE_SKEW_SECONDS = 2.0  # fixed lookback Lambda; reported before live execution
REST_STATE_LOOKBACK_SECONDS = 2.0
REST_COMPARE_DEPTH = 20          # reconciliation only; protocol v1.6 depth rules are unchanged
REST_RECONCILE_INTERVAL_SECONDS = 60.0
SEQUENCE_KEYS = {"sequence", "seq", "sequence_id", "update_id", "nonce", "version"}

REPORT_PATH = Path("bitpin_ws_diagnostic.json")
LOG_PATH = Path("bitpin_ws_diagnostic.jsonl")


# ----------------------------------------------------------------------------- helpers

def utc_now():
    return datetime.now(timezone.utc)


def iso(dt):
    return dt.isoformat() if dt else None


def parse_iso_utc(value):
    """ISO-8601 -> aware UTC datetime, or None. Never guesses a missing value."""
    if not isinstance(value, str) or not value:
        return None
    text = value.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    # fromisoformat before 3.11 accepts 3 or 6 fractional digits only: trim/pad.
    if "." in text:
        head, rest = text.split(".", 1)
        digits = ""
        i = 0
        while i < len(rest) and rest[i].isdigit():
            digits += rest[i]
            i += 1
        tail = rest[i:]
        digits = (digits + "000000")[:6]
        text = head + "." + digits + tail
    try:
        dt = datetime.fromisoformat(text)
    except ValueError:
        return None
    if dt.tzinfo is None:
        return None  # a time without a zone is not trusted
    return dt.astimezone(timezone.utc)


def to_decimal(value):
    try:
        number = Decimal(str(value))
    except (InvalidOperation, ValueError):
        return None
    return number if number.is_finite() else None


def parse_levels(raw_levels):
    """[[price, amount], ...] -> list of (Decimal, Decimal) or None if malformed."""
    if not isinstance(raw_levels, list):
        return None
    levels = []
    for row in raw_levels:
        if not isinstance(row, (list, tuple)) or len(row) < 2:
            return None
        price, amount = to_decimal(row[0]), to_decimal(row[1])
        if price is None or amount is None or price <= 0 or amount <= 0:
            return None
        levels.append((price, amount))
    return levels


def normalize_book(raw_bids, raw_asks):
    """Return a dict with sorted levels (bids high->low, asks low->high), or None."""
    bids, asks = parse_levels(raw_bids), parse_levels(raw_asks)
    if bids is None or asks is None:
        return None
    return {
        "bids": sorted(bids, key=lambda x: x[0], reverse=True),
        "asks": sorted(asks, key=lambda x: x[0]),
        "bids_arrived_sorted": bids == sorted(bids, key=lambda x: x[0], reverse=True),
        "asks_arrived_sorted": asks == sorted(asks, key=lambda x: x[0]),
    }


def book_problems(book):
    problems = []
    if not book["bids"] or not book["asks"]:
        problems.append("empty side")
        return problems
    if book["bids"][0][0] >= book["asks"][0][0]:
        problems.append("crossed book")
    if len(book["bids"]) < REQUIRED_LEVELS or len(book["asks"]) < REQUIRED_LEVELS:
        problems.append("fewer than %d levels on a side" % REQUIRED_LEVELS)
    return problems


def compare_books(a, b, depth=REQUIRED_LEVELS):
    """Compare the top `depth` levels of two normalized books."""
    top_a_bids, top_b_bids = a["bids"][:depth], b["bids"][:depth]
    top_a_asks, top_b_asks = a["asks"][:depth], b["asks"][:depth]
    return {
        "top_levels_identical": (len(top_a_bids) >= depth and len(top_b_bids) >= depth
                                 and len(top_a_asks) >= depth and len(top_b_asks) >= depth
                                 and top_a_bids == top_b_bids and top_a_asks == top_b_asks),
        "depth_complete": (len(top_a_bids) >= depth and len(top_b_bids) >= depth
                           and len(top_a_asks) >= depth and len(top_b_asks) >= depth),
        "best_bid_a": str(a["bids"][0][0]) if a["bids"] else None,
        "best_bid_b": str(b["bids"][0][0]) if b["bids"] else None,
        "best_ask_a": str(a["asks"][0][0]) if a["asks"] else None,
        "best_ask_b": str(b["asks"][0][0]) if b["asks"] else None,
    }


def split_frame(raw):
    """Centrifugo's JSON protocol may put several JSON objects, one per line, in one frame."""
    if isinstance(raw, bytes):
        raw = raw.decode("utf-8", errors="replace")
    return [line for line in raw.split("\n") if line.strip() != ""]


def find_keys(obj, wanted, path=""):
    """Return [(path, value)] for keys in `wanted`, searching nested dicts/lists. No guessing."""
    found = []
    if isinstance(obj, dict):
        for key, value in obj.items():
            here = path + "." + str(key) if path else str(key)
            if str(key).lower() in wanted:
                found.append((here, value))
            found.extend(find_keys(value, wanted, here))
    elif isinstance(obj, list):
        for index, value in enumerate(obj[:50]):
            found.extend(find_keys(value, wanted, "%s[%d]" % (path, index)))
    return found


# ----------------------------------------------------------------------------- collector

class Collector:
    """Receives raw frames, keeps statistics, never alters or invents data."""

    def __init__(self, log):
        self.log = log                       # log(record: dict)
        self.frames = 0
        self.non_json_lines = 0
        self.ping_count = 0
        self.pong_sent = 0
        self.last_heartbeat_at = None
        self.max_heartbeat_gap = 0.0
        self.connection_index = 0
        self.active_connection_id = None
        self.connection_active = False
        self.connection_ack_at = {}
        self.connection_ended_at = {}
        self.heartbeat_by_connection = {}
        self.first_publication_at = {}
        self.subscription_ack_at = {}
        self.live_publication_counts = {}
        self.first_publication_latency_seconds = {}
        self.publication_hashes = {}
        self.duplicate_hash_conflicts = 0
        self.connect_ack = False
        self.connect_info = {}
        self.subscribed = {}                 # channel -> True / False
        self.subscribe_errors = {}           # channel -> error object
        self.subscribe_results = {}          # latest channel -> reply body
        self.initial_subscription_results = {}
        self.recovery_results = {}
        self.subscription_history = {}       # channel -> list of subscription replies
        self.pending_subscriptions = {}      # command id -> channel
        self.recovery_positions = None       # channel -> {epoch, offset}
        self.recovery_mode = False
        self.last_offsets = {}               # channel -> last accepted Centrifugo offset
        self.offset_state = {}                # channel -> epoch and expected next offset
        self.offset_issues = []
        self.recovery_publications = {}       # publications embedded in recovery subscribe replies
        self.recovery_requested = {}
        self.next_id = 3
        self.errors = []
        self.disconnects = []
        self.reconnect_attempts = 0
        self.ob_pushes = []                  # dicts: received_at, event_time, book, problems...
        self.ob_invalid = 0
        self.ob_wrong_event = 0
        self.ob_wrong_symbol = 0
        self.market_pushes = 0
        self.market_events = {}
        self.other_pushes = 0
        # Raw Centrifugo envelope diagnostics: distinguish no server push from
        # a push that arrived in an unexpected/incomplete shape.
        self.protocol_push_frames = 0
        self.push_frames_by_channel = {}
        self.push_frames_missing_channel = 0
        self.push_frames_missing_pub = 0
        self.publications_missing_data = 0
        self.publication_data_types = {}
        self.publication_data_keys_by_channel = {}
        self.pub_offsets = []                # Centrifugo channel offsets (not exchange sequence)
        self.seen_publication_ids = set()    # local exactly-once guard per channel/epoch/offset
        self.duplicate_publications = 0
        self.publications_without_offset = 0
        self.sequence_candidates = []
        self.last_ob_push_at = None
        self.max_ob_silence = 0.0
        self.max_ob_event_silence = 0.0
        self.last_ob_event_time = None
        self.orderbook_silence_gaps = []
        self.orderbook_connection_active = False
        self.recovery_evidence = {}
        self.recovery_started_at = None
        self.intentional_disconnect_started_at = None
        self.market_event_times = {}
        self.heartbeat_times_by_connection = {}
        self.subscription_cycles = {channel: [] for channel in CHANNELS}
        self.started_at = None
        self.finished_at = None
        self._book_lock = threading.RLock()
        self.first_orderbook_event = threading.Event()
        self.orderbook_publication_count = 0
        self.rest_ws_comparison = None

    def snapshot_orderbook_state(self):
        """Take a consistent local snapshot for REST-vs-WebSocket reconciliation."""
        with self._book_lock:
            latest = dict(self.ob_pushes[-1]) if self.ob_pushes else None
            return {
                "publication_count": self.orderbook_publication_count,
                "valid_push_count": len(self.ob_pushes),
                "latest_valid_push": latest,
                "valid_pushes": list(self.ob_pushes),
                "subscribed": bool(self.subscribed.get(CHANNEL_ORDERBOOK)),
            }

    # -- outgoing commands --------------------------------------------------
    def connect_command(self):
        return json.dumps({"id": 1, "connect": {"name": "crypto-arbitrage-research-diagnostic"}})

    def subscribe_command(self, channel, command_id, recovery_position=None):
        request = {"channel": channel}
        if recovery_position is not None:
            # Centrifugo protocol: recover a positioned subscription from its epoch/offset.
            request.update({"recover": True, "epoch": recovery_position["epoch"],
                            "offset": recovery_position["offset"]})
        return json.dumps({"id": command_id, "subscribe": request})

    def positions_for_recovery(self):
        """Return only positions backed by a server epoch and a numeric channel offset."""
        positions = {}
        for channel in CHANNELS:
            initial = self.initial_subscription_results.get(channel, {})
            epoch = initial.get("epoch") if isinstance(initial, dict) else None
            offset = self.last_offsets.get(channel)
            if offset is None and isinstance(initial, dict):
                offset = initial.get("offset")
            if isinstance(epoch, str) and epoch and isinstance(offset, int) and not isinstance(offset, bool):
                positions[channel] = {"epoch": epoch, "offset": offset}
        return positions

    def _offset_issue(self, channel, reason, details=None):
        item = {"channel": channel, "reason": reason,
                "gap_origin": "test_created_intentional_disconnect" if self.recovery_mode else "observed_stream"}
        if details is not None:
            item["details"] = details
        self.offset_issues.append(item)
        state = self.offset_state.get(channel)
        if state is not None:
            state["continuity_verified"] = False

    def _accept_subscription(self, channel, result):
        if not isinstance(result, dict):
            self._offset_issue(channel, "subscription acknowledgement is not an object")
            return
        epoch, offset = result.get("epoch"), result.get("offset")
        if not isinstance(epoch, str) or not epoch:
            self._offset_issue(channel, "subscription acknowledgement has no epoch")
            return
        if not isinstance(offset, int) or isinstance(offset, bool):
            self._offset_issue(channel, "subscription acknowledgement has no integer offset")
            return
        previous = self.offset_state.get(channel)
        if previous is None:
            self.offset_state[channel] = {"epoch": epoch, "last_offset": offset,
                                          "expected_offset": offset + 1,
                                          "continuity_verified": True}
            self.last_offsets[channel] = offset
            return
        if not self.recovery_mode:
            # A plain transport reconnect is not a recovery handshake. Preserve
            # continuity only when the server cursor is unchanged at the new ack.
            continuity = bool(previous.get("continuity_verified", True))
            if epoch != previous.get("epoch"):
                self._offset_issue(channel, "epoch changed across transport reconnect",
                                   {"old_epoch": previous.get("epoch"), "new_epoch": epoch})
                continuity = False
            if offset != previous.get("last_offset"):
                self._offset_issue(channel, "server cursor moved across transport reconnect without replay",
                                   {"previous_offset": previous.get("last_offset"),
                                    "subscription_offset": offset})
                continuity = False
            self.offset_state[channel] = {"epoch": epoch, "last_offset": offset,
                                          "expected_offset": offset + 1,
                                          "continuity_verified": continuity}
            self.last_offsets[channel] = offset
            return
        if epoch != previous["epoch"]:
            self._offset_issue(channel, "epoch changed during recovery",
                               {"old_epoch": previous["epoch"], "new_epoch": epoch})
            self.offset_state[channel] = {"epoch": epoch, "last_offset": offset,
                                          "expected_offset": offset + 1,
                                          "continuity_verified": False}
            self.last_offsets[channel] = offset
            return
        pubs = result.get("publications", [])
        if pubs is None:
            pubs = []
        if not isinstance(pubs, list):
            self._offset_issue(channel, "recovery publications is not a list")
            return
        self.recovery_publications[channel] = pubs
        expected = previous["last_offset"] + 1
        last = previous["last_offset"]
        recovered_offsets = []
        for index, publication in enumerate(pubs):
            if not isinstance(publication, dict):
                self._offset_issue(channel, "malformed recovered publication", {"index": index})
                continue
            pub_epoch = publication.get("epoch", epoch)
            pub_offset = publication.get("offset")
            if pub_epoch != epoch:
                self._offset_issue(channel, "recovered publication epoch mismatch", {"index": index})
                continue
            if not isinstance(pub_offset, int) or isinstance(pub_offset, bool):
                self._offset_issue(channel, "recovered publication offset is not an integer", {"index": index})
                continue
            if pub_offset != expected:
                self._offset_issue(channel, "recovered publication offset gap/duplicate",
                                   {"expected": expected, "actual": pub_offset})
            expected = pub_offset + 1
            last = pub_offset
            recovered_offsets.append(pub_offset)
        # On recovered=true the reply offset is the requested cursor; recovered
        # publications advance it. On recovered=false the reply offset is the
        # stream top, so continue from that top while recording the missed range.
        recovered = result.get("recovered") is True
        response_offset = result.get("offset")
        missed_count = 0
        if not recovered and isinstance(response_offset, int) and not isinstance(response_offset, bool):
            missed_count = max(0, response_offset - previous["last_offset"])
            last = response_offset
        self.offset_state[channel] = {"epoch": epoch, "last_offset": last,
                                      "expected_offset": last + 1,
                                      "continuity_verified": previous.get("continuity_verified", True)
                                      and recovered
                                      and not any(x["channel"] == channel for x in self.offset_issues)}
        self.last_offsets[channel] = last
        self.recovery_evidence.setdefault(channel, {}).update({
            "epoch_before": previous.get("epoch"), "epoch_after": epoch,
            "sent_offset": (self.recovery_positions or {}).get(channel, {}).get("offset"),
            "recovered": recovered, "recovered_publication_count": len(recovered_offsets),
            "recovered_publication_offsets": recovered_offsets,
            "response_offset": response_offset, "missed_count": missed_count,
            "first_subsequent_push_offset": None})

    def _check_publication_offset(self, channel, pub):
        if not isinstance(pub, dict) or "offset" not in pub:
            self._offset_issue(channel, "publication has no Centrifugo offset")
            return
        offset = pub.get("offset")
        if not isinstance(offset, int) or isinstance(offset, bool):
            self._offset_issue(channel, "publication offset is not an integer")
            return
        state = self.offset_state.get(channel)
        if state is None:
            self._offset_issue(channel, "publication received without subscription cursor", {"actual": offset})
            return
        expected = state["expected_offset"]
        if offset != expected:
            self._offset_issue(channel, "publication offset gap/duplicate/reversal",
                               {"expected": expected, "actual": offset})
        state["last_offset"] = offset
        state["expected_offset"] = offset + 1
        self.last_offsets[channel] = offset

    # -- incoming frames ----------------------------------------------------
    def handle_frame(self, raw, received_at):
        """Process one WebSocket frame. Returns a list of text frames to send back."""
        self.frames += 1
        raw_text = raw.decode("utf-8", errors="replace") if isinstance(raw, bytes) else raw
        self.log({"source": "ws", "received_at_utc": iso(received_at), "raw_frame": raw_text})
        replies = []
        for line in split_frame(raw_text):
            try:
                payload = json.loads(line)
            except (json.JSONDecodeError, TypeError):
                self.non_json_lines += 1
                continue
            replies.extend(self._handle_payload(payload, received_at))
        return replies

    def _handle_payload(self, payload, received_at):
        replies = []
        if not isinstance(payload, dict):
            return replies
        if payload == {}:                    # Centrifugo ping -> answer with the same empty object
            self.ping_count += 1
            self.pong_sent += 1
            connection_id = self.active_connection_id or "unknown"
            heartbeat = self.heartbeat_by_connection.setdefault(connection_id, {
                "count": 0, "max_gap_seconds": 0.0, "last_at": None, "first_at": None})
            if heartbeat["first_at"] is None:
                heartbeat["first_at"] = received_at
            if heartbeat["last_at"] is not None:
                gap = (received_at - heartbeat["last_at"]).total_seconds()
                heartbeat["max_gap_seconds"] = max(heartbeat["max_gap_seconds"], gap)
                self.max_heartbeat_gap = max(self.max_heartbeat_gap, gap)
            heartbeat["count"] += 1
            heartbeat["last_at"] = received_at
            self.heartbeat_times_by_connection.setdefault(connection_id, []).append(received_at)
            self.last_heartbeat_at = received_at
            replies.append("{}")
            return replies
        if "error" in payload and payload.get("id") is not None:
            self._on_command_error(payload)
            return replies
        if payload.get("id") == 1 and "connect" in payload:
            self.connect_ack = True
            self.connection_active = True
            self.connection_ack_at[self.active_connection_id or "unknown"] = received_at
            body = payload["connect"] if isinstance(payload["connect"], dict) else {}
            self.connect_info = {k: body.get(k) for k in ("ping", "pong", "version", "expires")
                                 if k in body}
            for index, channel in enumerate(CHANNELS):
                command_id = 2 + index
                self.pending_subscriptions[command_id] = channel
                position = None
                if self.recovery_mode and self.recovery_positions:
                    position = self.recovery_positions.get(channel)
                self.recovery_requested[channel] = position is not None
                replies.append(self.subscribe_command(channel, command_id, position))
            return replies
        if "push" in payload and isinstance(payload["push"], dict):
            self._record_push_envelope(payload["push"])
            self._on_push(payload["push"], received_at)
            return replies
        if "subscribe" in payload and (payload.get("id") in self.pending_subscriptions
                                       or payload.get("id") in (2, 3)):
            command_id = payload["id"]
            channel = self.pending_subscriptions.pop(command_id, CHANNELS[command_id - 2])
            result = payload["subscribe"] if isinstance(payload["subscribe"], dict) else {}
            self.subscribed[channel] = True
            if channel == CHANNEL_ORDERBOOK:
                self.orderbook_connection_active = True
            self.subscription_ack_at[channel] = received_at
            self.subscription_cycles.setdefault(channel, []).append({
                "connection_id": self.active_connection_id,
                "subscription_ack_at_utc": iso(received_at),
                "first_publication_at_utc": None,
                "first_publication_latency_seconds": None})
            self.subscribe_results[channel] = result
            self.subscription_history.setdefault(channel, []).append(result)
            if self.recovery_mode:
                self.recovery_results[channel] = result
            else:
                self.initial_subscription_results[channel] = result
            self._accept_subscription(channel, result)
            return replies
        return replies

    def _on_command_error(self, payload):
        command_id = payload.get("id")
        if command_id == 1:
            self.errors.append({"stage": "connect", "detail": payload["error"]})
        elif command_id in self.pending_subscriptions or command_id in (2, 3):
            channel = self.pending_subscriptions.pop(command_id, CHANNELS[command_id - 2])
            self.subscribed[channel] = False
            self.subscribe_errors[channel] = payload["error"]
            if self.recovery_mode:
                self.recovery_results[channel] = {"error": payload["error"]}
        else:
            self.errors.append({"stage": "command_%s" % command_id, "detail": payload["error"]})

    def _record_push_envelope(self, push):
        """Record protocol envelope shape without interpreting unknown payloads."""
        self.protocol_push_frames += 1
        channel = push.get("channel")
        if not isinstance(channel, str) or not channel:
            self.push_frames_missing_channel += 1
            channel_key = "<missing>"
        else:
            channel_key = channel
        self.push_frames_by_channel[channel_key] = self.push_frames_by_channel.get(channel_key, 0) + 1
        pub = push.get("pub")
        if not isinstance(pub, dict):
            self.push_frames_missing_pub += 1
            return
        if "data" not in pub:
            self.publications_missing_data += 1
            data_type = "<missing>"
        else:
            data = pub.get("data")
            data_type = type(data).__name__
            if isinstance(data, dict):
                keys = sorted(str(key) for key in data.keys())
                by_channel = self.publication_data_keys_by_channel.setdefault(channel_key, {})
                signature = ",".join(keys[:40])
                by_channel[signature] = by_channel.get(signature, 0) + 1
        self.publication_data_types[data_type] = self.publication_data_types.get(data_type, 0) + 1

    def _on_push(self, push, received_at):
        channel = push.get("channel")
        pub = push.get("pub")
        data = pub.get("data") if isinstance(pub, dict) else None
        if isinstance(pub, dict) and "offset" in pub:
            self.pub_offsets.append(pub["offset"])
        if channel in CHANNELS:
            if self.recovery_mode and channel in self.recovery_evidence:
                evidence = self.recovery_evidence[channel]
                if evidence.get("first_subsequent_push_offset") is None and isinstance(pub, dict):
                    evidence["first_subsequent_push_offset"] = pub.get("offset")
            if not isinstance(pub, dict) or "offset" not in pub:
                self.publications_without_offset += 1
            else:
                state = self.offset_state.get(channel, {})
                epoch = pub.get("epoch", state.get("epoch", "unknown"))
                offset = pub.get("offset")
                identity = (channel, str(epoch), json.dumps(offset, sort_keys=True))
                content_hash = hashlib.sha256(json.dumps(pub, sort_keys=True, ensure_ascii=False,
                                                          separators=(",", ":")).encode("utf-8")).hexdigest()
                previous_hash = self.publication_hashes.get(identity)
                if previous_hash is not None:
                    self.duplicate_publications += 1
                    if previous_hash != content_hash:
                        self.duplicate_hash_conflicts += 1
                        self._offset_issue(channel, "same channel/epoch/offset received with different content",
                                           {"epoch": str(epoch), "offset": offset,
                                            "previous_sha256": previous_hash,
                                            "new_sha256": content_hash})
                    return  # raw frame remains logged; duplicate is not processed twice
                self.publication_hashes[identity] = content_hash
                self.seen_publication_ids.add(identity)
            self.live_publication_counts[channel] = self.live_publication_counts.get(channel, 0) + 1
            if channel in CHANNELS:
                cycles = self.subscription_cycles.setdefault(channel, [])
                if cycles and cycles[-1].get("first_publication_at_utc") is None:
                    ack_text = cycles[-1].get("subscription_ack_at_utc")
                    ack_at = parse_iso_utc(ack_text)
                    cycles[-1]["first_publication_at_utc"] = iso(received_at)
                    cycles[-1]["first_publication_latency_seconds"] = round(
                        (received_at - ack_at).total_seconds(), 6) if ack_at else None
                if channel not in self.first_publication_at:
                    self.first_publication_at[channel] = iso(received_at)
                    ack_at = self.subscription_ack_at.get(channel)
                    if ack_at is not None:
                        self.first_publication_latency_seconds[channel] = round(
                            (received_at - ack_at).total_seconds(), 6)
            self._check_publication_offset(channel, pub)
        if channel == CHANNEL_ORDERBOOK:
            with self._book_lock:
                self.orderbook_publication_count += 1
                self._on_orderbook(data, received_at, pub)
        elif channel == CHANNEL_MARKET:
            self.market_pushes += 1
            event = data.get("event") if isinstance(data, dict) else None
            self.market_events[str(event)] = self.market_events.get(str(event), 0) + 1
            if isinstance(data, dict):
                self.market_event_times.setdefault(str(event), []).append(received_at)
        else:
            self.other_pushes += 1

    def _on_orderbook(self, data, received_at, publication=None):
        if self.last_ob_push_at is not None:
            gap = (received_at - self.last_ob_push_at).total_seconds()
            self.max_ob_silence = max(self.max_ob_silence, gap)
            self.orderbook_silence_gaps.append({"basis": "local_receive_time", "seconds": gap,
                                                "start_utc": iso(self.last_ob_push_at),
                                                "end_utc": iso(received_at)})
        self.last_ob_push_at = received_at
        if not isinstance(data, dict):
            self.ob_invalid += 1
            return
        if data.get("event") != "market_data":
            self.ob_wrong_event += 1
            return
        if data.get("symbol") != SYMBOL:
            self.ob_wrong_symbol += 1
            return
        for path, value in find_keys(data, SEQUENCE_KEYS):
            if len(self.sequence_candidates) < 20:
                self.sequence_candidates.append({"path": path, "value": value})
        book = normalize_book(data.get("bids"), data.get("asks"))
        if book is None:
            self.ob_invalid += 1
            return
        event_time = parse_iso_utc(data.get("event_time"))
        if event_time is not None and self.last_ob_event_time is not None:
            event_gap = (event_time - self.last_ob_event_time).total_seconds()
            if event_gap >= 0:
                self.max_ob_event_silence = max(self.max_ob_event_silence, event_gap)
                self.orderbook_silence_gaps.append({"basis": "event_time", "seconds": event_gap,
                                                    "start_utc": iso(self.last_ob_event_time),
                                                    "end_utc": iso(event_time)})
        if event_time is not None:
            self.last_ob_event_time = event_time
        self.ob_pushes.append({
            "received_at": received_at,
            "offset": publication.get("offset") if isinstance(publication, dict) else None,
            "epoch": publication.get("epoch") if isinstance(publication, dict) else None,
            "connection_id": self.active_connection_id,
            "event_time_raw": data.get("event_time"),
            "event_time": event_time,
            "book": book,
            "symbol": data.get("symbol"),
            "problems": book_problems(book),
        })
        self.first_orderbook_event.set()


def perform_rest_ws_comparison(collector, fetch_fn,
                               lookback_seconds=REST_STATE_LOOKBACK_SECONDS):
    """Compare REST with WS states whose event_time validity interval overlaps the REST window."""
    before = collector.snapshot_orderbook_state()
    rest = fetch_fn()
    after = collector.snapshot_orderbook_state()
    request_started = parse_iso_utc(rest.get("request_started_at_utc"))
    rest_received = parse_iso_utc(rest.get("received_at_utc"))
    result = {
        "status": "inconclusive", "reason": None,
        "lookback_lambda_seconds": lookback_seconds,
        "rest_request_started_at_utc": rest.get("request_started_at_utc"),
        "rest_received_at_utc": rest.get("received_at_utc"),
        "websocket_publication_count_before": before["publication_count"],
        "websocket_publication_count_after": after["publication_count"],
        "websocket_publications_during_rest_request": after["publication_count"] - before["publication_count"],
        "comparison_depth": REST_COMPARE_DEPTH, "candidate_count": 0,
        "candidate_results": [], "matched_state_index": None,
        "matched_offset": None,
        "equivalence_class_offsets": None,
        "rest_delay_from_request_start_until_superseded_seconds": None,
        "rest_level_counts": {"bids": rest.get("bids"), "asks": rest.get("asks")},
        "validity_basis": "event_time until next publication event_time; event_time provenance remains unverified",
    }
    if not before["subscribed"] or not after["subscribed"] or not collector.orderbook_connection_active:
        result["status"] = "uncomparable"
        result["reason"] = "WebSocket connection/subscription was not active through final REST comparison"
        return result
    if not rest.get("ok") or rest.get("book") is None:
        result["reason"] = "REST request or orderbook validation failed"
        return result
    if rest.get("problems"):
        result["reason"] = "REST orderbook failed structural validity checks"
        return result
    if len(rest["book"]["bids"]) < REST_COMPARE_DEPTH or len(rest["book"]["asks"]) < REST_COMPARE_DEPTH:
        result["reason"] = "REST snapshot does not contain 20 levels on both sides"
        return result
    if request_started is None or rest_received is None:
        result["reason"] = "REST request start/receive timestamp missing or invalid"
        return result
    window_start = request_started - __import__("datetime").timedelta(seconds=lookback_seconds)
    window_end = rest_received
    # Preserve publication arrival order: validity ends at the next publication,
    # not at the next timestamp after sorting (which could hide time reversals).
    pushes = [p for p in after["valid_pushes"] if p.get("event_time") is not None]
    eligible = []
    for index, candidate in enumerate(pushes):
        valid_start = candidate["event_time"]
        valid_end = pushes[index + 1]["event_time"] if index + 1 < len(pushes) else None
        overlaps = (valid_start <= window_end
                    and (valid_end is None or (valid_end > valid_start and valid_end > window_start)))
        if not overlaps or candidate.get("problems"):
            continue
        next_received = pushes[index + 1]["received_at"] if index + 1 < len(pushes) else None
        superseded = valid_end
        delay_bounds = None
        if superseded is not None:
            low = (superseded - request_started).total_seconds()
            high = (superseded - window_start).total_seconds()
            delay_bounds = {"lower_seconds": round(low, 6), "upper_seconds": round(high, 6)}
        eligible.append((candidate, valid_start, valid_end, delay_bounds, next_received))
    if not eligible:
        result["reason"] = "no WebSocket event_time validity interval overlapped the bounded REST request window"
        return result
    for index, (candidate, valid_start, valid_end, delay_bounds, next_received) in enumerate(eligible):
        comparison = compare_books(rest["book"], candidate["book"], REST_COMPARE_DEPTH)
        result["candidate_results"].append({
            "state_index": index, "offset": candidate.get("offset"),
            "websocket_received_at_utc": iso(candidate["received_at"]),
            "valid_from_event_time_utc": iso(valid_start),
            "valid_until_event_time_utc": iso(valid_end),
            "superseded_received_at_utc": iso(next_received),
            "rest_delay_from_request_start_until_superseded_seconds": delay_bounds,
            "top_levels_identical": comparison["top_levels_identical"],
            "comparison": comparison})
    matches = [x for x in result["candidate_results"] if x["top_levels_identical"]]
    result["candidate_count"] = len(result["candidate_results"])
    if matches:
        result["comparison"] = matches[0]["comparison"]
        # Several overlapping states can match. If their COMPLETE books (every level and side
        # this tool holds) are identical, they are one equivalence class: REST equals all of
        # them, so the match is unambiguous even though the exact state cannot be named.
        equivalent = False
        if len(matches) > 1:
            first_book = eligible[matches[0]["state_index"]][0]["book"]
            equivalent = all(
                eligible[x["state_index"]][0]["book"]["bids"] == first_book["bids"]
                and eligible[x["state_index"]][0]["book"]["asks"] == first_book["asks"]
                for x in matches[1:])
        if len(matches) > 1 and equivalent:
            result["status"] = "match"
            result["reason"] = ("REST top-20 matched consecutive WebSocket validity states whose "
                                "complete books are identical (one equivalence class)")
            result["equivalence_class_offsets"] = [x["offset"] for x in matches]
        elif len(matches) > 1:
            result["status"] = "indistinguishable"
            result["reason"] = ("multiple validity states have identical top-20 books "
                                "but differ in deeper levels")
        else:
            result["status"] = "match"
            result["reason"] = "REST top-20 matched one overlapping WebSocket validity state"
        result["matched_state_index"] = matches[0]["state_index"] if len(matches) == 1 else None
        result["matched_offset"] = matches[0]["offset"] if len(matches) == 1 else None
        result["matching_state_indices"] = [x["state_index"] for x in matches]
        result["matching_offsets"] = [x["offset"] for x in matches]
        result["rest_delay_from_request_start_until_superseded_seconds"] = (
            matches[0]["rest_delay_from_request_start_until_superseded_seconds"] if len(matches) == 1 else None)
    else:
        result["comparison"] = result["candidate_results"][-1]["comparison"]
        if any(not x["comparison"].get("depth_complete") for x in result["candidate_results"]):
            result["status"] = "inconclusive"
            result["reason"] = "one or more candidate states lack 20 levels on both sides; top-20 comparison is incomplete"
        else:
            result["status"] = "different"
            result["reason"] = "REST top-20 differed from every overlapping WebSocket validity state"
    return result


def stats(values):
    if not values:
        return None
    return {"min": min(values), "median": statistics.median(values), "max": max(values),
            "count": len(values)}


def freshness_verdict(collector):
    """Check event_time formatting/order/relative latency; never certify its provenance."""
    reasons = []
    pushes = collector.ob_pushes
    if not pushes:
        return "NOT_VERIFIED", ["no valid orderbook push was received"], None, None
    with_time = [p for p in pushes if p["event_time"] is not None]
    if len(with_time) < len(pushes):
        reasons.append("%d of %d orderbook pushes have no parsable event_time" %
                       (len(pushes) - len(with_time), len(pushes)))
    latencies = [(p["received_at"] - p["event_time"]).total_seconds() for p in with_time]
    times = [p["event_time"] for p in with_time]
    monotonic = all(times[i] <= times[i + 1] for i in range(len(times) - 1))
    if not monotonic:
        reasons.append("event_time is not non-decreasing in arrival order")
    if latencies:
        if min(latencies) < -SKEW_TOLERANCE_SECONDS:
            reasons.append("event_time is in the future by more than %.0f s (clock skew?)" % SKEW_TOLERANCE_SECONDS)
        if max(latencies) > MAX_AGE_SECONDS:
            reasons.append("receive minus event_time exceeded %.0f s" % MAX_AGE_SECONDS)
    reasons.append("event_time provenance is undocumented and unverified")
    return "NOT_VERIFIED", reasons, stats(latencies), monotonic

def recovery_verdict(collector, channel=CHANNEL_ORDERBOOK):
    result = collector.recovery_results.get(channel, {})
    if channel not in (collector.recovery_positions or {}):
        return "NO", ["no valid epoch/offset was available for recovery"]
    if not collector.recovery_requested.get(channel):
        return "NO", ["recovery was not requested"]
    if not isinstance(result, dict) or result.get("error"):
        return "NO", ["recovery subscription failed"]
    if result.get("recovered") is not True:
        return "NO", ["server did not confirm recovered=true"]
    state = collector.offset_state.get(channel, {})
    if not state.get("continuity_verified"):
        return "NO", ["channel epoch/offset continuity was not verified"]
    if any(item.get("channel") == channel for item in collector.offset_issues):
        return "NO", ["channel offset/epoch validation reported an issue"]
    return "YES", []

def recovery_detail(collector, channel=CHANNEL_ORDERBOOK):
    """Distinguish a real replay from a successful recovery with nothing to replay."""
    status, reasons = recovery_verdict(collector, channel)
    if status != "YES":
        return "NO", reasons, None
    evidence = collector.recovery_evidence.get(channel, {})
    count = evidence.get("recovered_publication_count")
    if count is None:
        count = len(collector.recovery_publications.get(channel, []) or [])
    if count > 0:
        return "YES_REPLAYED", [], "recovered publications were returned and offset-checked"
    sent = (collector.recovery_positions or {}).get(channel, {}).get("offset")
    result = collector.recovery_results.get(channel, {})
    same_cursor = (isinstance(result, dict) and sent is not None
                   and result.get("offset") == sent
                   and evidence.get("epoch_before") == evidence.get("epoch_after")
                   and evidence.get("missed_count") == 0)
    if same_cursor:
        return "YES_NOTHING_MISSED", [], "server reported no missed publications; no replay was exercised"
    return "NO", ["recovered=true without publications, but cursor/epoch evidence is incomplete"], None


def orderbook_no_publication_evidence(collector, finished):
    """Summarize subscription-cursor evidence when no live orderbook push arrived."""
    history = collector.subscription_history.get(CHANNEL_ORDERBOOK, [])
    offsets = [x.get("offset") for x in history if isinstance(x, dict)]
    epochs = [x.get("epoch") for x in history if isinstance(x, dict)]
    first_ack = None
    cycles = collector.subscription_cycles.get(CHANNEL_ORDERBOOK, [])
    if cycles:
        first_ack = parse_iso_utc(cycles[0].get("subscription_ack_at_utc"))
    replayed = bool(collector.recovery_publications.get(CHANNEL_ORDERBOOK))
    unchanged = None
    if len(history) >= 2 and all(isinstance(x, int) and not isinstance(x, bool) for x in offsets):
        unchanged = len(set(offsets)) == 1 and len(set(epochs)) == 1 and not replayed
    return {
        "orderbook_publications_received": collector.orderbook_publication_count,
        "first_subscription_ack_at_utc": iso(first_ack),
        "seconds_from_first_subscription_ack_to_report_end": (
            round((finished - first_ack).total_seconds(), 3) if first_ack else None),
        "subscription_ack_offsets": offsets,
        "subscription_ack_epochs": epochs,
        "server_offset_unchanged_across_subscription_acks": unchanged,
        "meaning": ("server-side evidence that the channel published nothing between acknowledgements"
                    if unchanged else
                    "server offset moved or evidence is incomplete: publications may have been missed"
                    if unchanged is False else
                    "fewer than two subscription acknowledgements: no server-side confirmation"),
    }


def orderbook_absence_assessment(collector, finished, rest_start_vs_end):
    """Separate 'server published nothing' from 'client lost or rejected it'.

    Only meaningful when no VALID orderbook push exists. It records the evidence and a
    conservative label; it never states WHY the server published nothing.
    """
    if collector.ob_pushes:
        return None
    evidence = orderbook_no_publication_evidence(collector, finished)
    envelopes = collector.push_frames_by_channel.get(CHANNEL_ORDERBOOK, 0)
    acks = len(collector.subscription_history.get(CHANNEL_ORDERBOOK, []))
    unchanged = evidence["server_offset_unchanged_across_subscription_acks"]
    if acks == 0:
        label = "SUBSCRIPTION_NOT_CONFIRMED"
    elif envelopes > 0:
        label = "ORDERBOOK_ENVELOPES_RECEIVED_BUT_NONE_VALID"
    elif unchanged is True:
        label = "NO_ORDERBOOK_ENVELOPE_AND_SERVER_CURSOR_UNCHANGED"
    elif unchanged is False:
        label = "NO_ORDERBOOK_ENVELOPE_BUT_SERVER_CURSOR_MOVED"
    else:
        label = "NO_ORDERBOOK_ENVELOPE_SERVER_CURSOR_UNCONFIRMED"
    return {
        "label": label,
        "orderbook_subscription_acknowledgements": acks,
        "orderbook_envelopes_received": envelopes,
        "market_envelopes_received": collector.push_frames_by_channel.get(CHANNEL_MARKET, 0),
        "orderbook_invalid_unexpected_or_wrong_symbol": (
            collector.ob_invalid + collector.ob_wrong_event + collector.ob_wrong_symbol),
        "server_offset_unchanged_across_subscription_acks": unchanged,
        "rest_start_end_top20_identical": (
            rest_start_vs_end["top20_identical"] if rest_start_vs_end else None),
        "consistent_with_server_not_publishing": label == "NO_ORDERBOOK_ENVELOPE_AND_SERVER_CURSOR_UNCHANGED",
        "limits": [
            "based on Centrifugo offsets (incremented per publication) and on envelopes seen by this client",
            "cannot show why the channel was quiet (no book change vs. a publisher-side fault)",
            "does not show that the market was quiet; REST start/end equality is a weak side check only",
        ],
    }


def build_report(collector, rest_start, rest_end, started, finished, duration):
    ob_total = collector.orderbook_publication_count
    collector.finished_at = finished
    no_ob = ob_total == 0
    event_points = sum(1 for item in collector.ob_pushes if item["event_time"] is not None)
    no_event_silence = event_points < 2
    no_ob_evidence = orderbook_no_publication_evidence(collector, finished) if no_ob else None
    # Keep the final quiet tail separate from gaps between two publications.
    # Both matter for freshness, but they answer different diagnostic questions.
    trailing_silence = None
    if collector.last_ob_push_at is not None:
        trailing_gap = max(0.0, (finished - collector.last_ob_push_at).total_seconds())
        trailing_silence = {
            "basis": "local_receive_time",
            "seconds": round(trailing_gap, 6),
            "start_utc": iso(collector.last_ob_push_at),
            "end_utc": iso(finished),
            "over_protocol_threshold": trailing_gap > MAX_AGE_SECONDS,
        }
    interpublication_gaps = [
        gap for gap in collector.orderbook_silence_gaps
        if gap.get("basis") == "local_receive_time"
    ]
    max_interpublication_gap = max(
        (gap["seconds"] for gap in interpublication_gaps), default=None
    )
    trailing_gap_value = trailing_silence["seconds"] if trailing_silence else None
    overall_max_silence = max(
        [value for value in (max_interpublication_gap, trailing_gap_value) if value is not None],
        default=None,
    )
    verdict, freshness_reasons, latency, monotonic = freshness_verdict(collector)
    full_books = sum(1 for p in collector.ob_pushes if p["book"]["bids"] and p["book"]["asks"])

    rest_start_vs_end = None
    if rest_start.get("book") and rest_end.get("book"):
        comparison = compare_books(rest_start["book"], rest_end["book"], REST_COMPARE_DEPTH)
        rest_start_vs_end = {
            "top20_identical": comparison["top_levels_identical"],
            "depth_complete": comparison["depth_complete"],
            "note": "REST start vs REST end only; this is NOT a WebSocket comparison and does not change rest_vs_websocket.status",
        }
    reconcile = collector.rest_ws_comparison or {
        "status": "inconclusive",
        "reason": "no in-session REST/WebSocket comparison was completed",
    }

    absence_assessment = orderbook_absence_assessment(collector, finished, rest_start_vs_end)

    recovery_by_channel = {}
    for channel in CHANNELS:
        channel_status, channel_reasons, channel_basis = recovery_detail(collector, channel)
        recovery_by_channel[channel] = {"recovery_verified": channel_status,
                                        "recovery_basis": channel_basis,
                                        "reasons_if_no": channel_reasons,
                                        "requested": collector.recovery_requested.get(channel, False),
                                        "result": collector.recovery_results.get(channel)}
    channel_recovery_statuses = {
        channel: value["recovery_verified"] for channel, value in recovery_by_channel.items()
    }
    status_values = list(channel_recovery_statuses.values())
    # Aggregate status must not hide a successful replay on one channel merely
    # because another channel had no publications to replay.
    if status_values and all(value == "YES_REPLAYED" for value in status_values):
        recovery_status = "YES"
    elif any(value == "YES_REPLAYED" for value in status_values):
        recovery_status = "PARTIAL"
    elif status_values and all(value == "YES_NOTHING_MISSED" for value in status_values):
        recovery_status = "NOT_EXERCISED"
    elif any(value in ("YES_NOTHING_MISSED", "YES_REPLAYED") for value in status_values):
        recovery_status = "PARTIAL"
    else:
        recovery_status = "NO"
    recovery_reasons = []
    for channel, details in recovery_by_channel.items():
        channel_status = details["recovery_verified"]
        if channel_status == "YES_NOTHING_MISSED":
            recovery_reasons.append(
                f"{channel}: server confirmed no missed publications; replay was not exercised"
            )
        elif channel_status == "NO":
            recovery_reasons.extend(
                f"{channel}: {reason}" for reason in details["reasons_if_no"]
            )
    recovery_basis = "per-channel recovery results; aggregate status does not imply every channel replayed"
    for channel in CHANNELS:
        evidence = collector.recovery_evidence.setdefault(channel, {})
        evidence.setdefault("epoch_before", (collector.recovery_positions or {}).get(channel, {}).get("epoch"))
        evidence.setdefault("sent_offset", (collector.recovery_positions or {}).get(channel, {}).get("offset"))
        evidence.setdefault("epoch_after", collector.recovery_results.get(channel, {}).get("epoch")
                            if isinstance(collector.recovery_results.get(channel), dict) else None)
        evidence.setdefault("recovered", collector.recovery_results.get(channel, {}).get("recovered")
                            if isinstance(collector.recovery_results.get(channel), dict) else None)
        evidence.setdefault("recovered_publication_count", len(collector.recovery_publications.get(channel, [])))
        evidence.setdefault("recovered_publication_offsets", [p.get("offset") for p in collector.recovery_publications.get(channel, []) if isinstance(p, dict)])
        evidence.setdefault("first_subsequent_push_offset", None)
        evidence.setdefault("missed_count", None)
        recovery_by_channel[channel]["evidence"] = evidence

    usable_reasons = []
    if not collector.ob_pushes:
        usable_reasons.append("no orderbook pushes received")
        if no_ob_evidence and no_ob_evidence["server_offset_unchanged_across_subscription_acks"] is False:
            usable_reasons.append("server orderbook offset moved or recovery returned publications while no orderbook push was received")
    else:
        if any(p["problems"] for p in collector.ob_pushes):
            usable_reasons.append("some pushed books fail validity checks (see book_problems)")
    if collector.ob_invalid or collector.ob_wrong_event or collector.ob_wrong_symbol:
        usable_reasons.append("invalid, unexpected-event, or wrong-symbol orderbook pushes were observed")
    if not collector.sequence_candidates:
        usable_reasons.append("no exchange-level sequence field was observed")
    if collector.offset_issues:
        usable_reasons.append("Centrifugo offset/epoch continuity validation reported issues")
    if not collector.offset_state.get(CHANNEL_ORDERBOOK, {}).get("continuity_verified"):
        usable_reasons.append("Centrifugo orderbook stream continuity is not verified")
    usable_reasons.append("event_time provenance is unverified; market-data freshness is not established")
    if not collector.subscribed.get(CHANNEL_ORDERBOOK):
        usable_reasons.append("orderbook subscription not confirmed")
    usable = "YES" if not usable_reasons else "NO"

    problem_counts = {}
    for p in collector.ob_pushes:
        for problem in p["problems"]:
            problem_counts[problem] = problem_counts.get(problem, 0) + 1

    for gap in collector.orderbook_silence_gaps:
        if gap.get("basis") != "local_receive_time":
            continue
        gap_start = parse_iso_utc(gap.get("start_utc"))
        gap_end = parse_iso_utc(gap.get("end_utc"))
        if gap_start is None or gap_end is None:
            continue
        gap["liveness_evidence_same_interval"] = {
            "heartbeat_count_by_connection": {connection_id: sum(1 for t in times if gap_start <= t <= gap_end)
                for connection_id, times in collector.heartbeat_times_by_connection.items()},
            "candle_update_count": sum(1 for t in collector.market_event_times.get("candle_update", []) if gap_start <= t <= gap_end),
            "currency_price_update_count": sum(1 for t in collector.market_event_times.get("currency_price_update", []) if gap_start <= t <= gap_end),
        }

    report = {
        "tool": "bitpin_ws_diagnostic.py",
        "mode": "public_read_only",
        "trading_enabled": False,
        "api_key_used": False,
        "symbol": SYMBOL,
        "rest_url": REST_BASE + REST_ORDERBOOK_PATH,
        "ws_url": WS_URL,
        "channels_tested": CHANNELS,
        "documentation_basis": {
            "source": "official Bitpin SDK repository (bitpin-dev/bitpin-sdk): spec/bitpin.yaml, "
                      "docs/en/websocket.md, python ws/parse.py and tests",
            "docs_bitpin_ir_read": False,
            "note": "channel names and event_time field come from the SDK; they are not "
                    "confirmed by a guarantee about freshness or sequencing",
        },
        "started_at_utc": iso(started),
        "finished_at_utc": iso(finished),
        "duration_seconds_requested": duration,
        "duration_seconds_actual": round((finished - started).total_seconds(), 3),
        "rest_snapshot": {
            "start": {k: v for k, v in rest_start.items() if k != "book"},
            "end": {k: v for k, v in rest_end.items() if k != "book"},
            "has_exchange_timestamp": False,
            "note": "REST orderbook body has asks/bids only; no timestamp was found in it",
        },
        "websocket": {
            "connected": collector.connect_ack,
            "connection_active_at_report_end": collector.connection_active,
            "transport_reconnect_attempts": collector.reconnect_attempts,
            "disconnect_events": collector.disconnects,
            "connect_info": collector.connect_info,
            "subscriptions": {c: collector.subscribed.get(c, False) for c in CHANNELS},
            "subscription_errors": collector.subscribe_errors,
            "subscription_results": collector.subscribe_results,
            "disconnects": collector.disconnects,
            "frames": collector.frames,
            "non_json_lines": collector.non_json_lines,
            "heartbeat_pings": collector.ping_count,
            "heartbeat_pongs_sent": collector.pong_sent,
            "heartbeat_semantics": "Centrifugo protocol empty-object ping answered by empty-object pong; connection liveness only, not subscription health or market-data freshness",
            "max_heartbeat_gap_seconds": round(collector.max_heartbeat_gap, 3),
            "heartbeat_by_connection": {key: {"count": value["count"],
                "max_gap_seconds": round(value["max_gap_seconds"], 3),
                "connect_ack_to_first_ping_seconds": (
                    round((value["first_at"] - collector.connection_ack_at[key]).total_seconds(), 3)
                    if value.get("first_at") is not None and key in collector.connection_ack_at else None),
                "last_ping_to_connection_end_seconds": (
                    round((collector.connection_ended_at[key] - value["last_at"]).total_seconds(), 3)
                    if value.get("last_at") is not None and key in collector.connection_ended_at else None)}
                for key, value in collector.heartbeat_by_connection.items()},
            "market_liveness_by_interval": {"market_event_counts": collector.market_events,
                "candle_update_count": collector.market_events.get("candle_update", 0),
                "currency_price_update_count": collector.market_events.get("currency_price_update", 0),
                "note": "market events are correlated only at whole-run scope; no per-silence-window inference is made"},
            "first_publication_at_utc_by_channel": collector.first_publication_at,
            "first_publication_latency_seconds_by_channel": collector.first_publication_latency_seconds,
            "first_publication_latency_definition": "seconds from each subscription acknowledgement to its first subsequent live push; publications embedded in a recovery subscribe reply are not counted",
            "subscription_cycles_by_channel": collector.subscription_cycles,
        },
        "messages": {
            "orderbook_pushes_valid": len(collector.ob_pushes),
            "orderbook_pushes_invalid": collector.ob_invalid,
            "orderbook_pushes_unexpected_event_name": collector.ob_wrong_event,
            "orderbook_pushes_wrong_symbol": collector.ob_wrong_symbol,
            "market_pushes": collector.market_pushes,
            "market_pushes_scope": "live pushes only; publications embedded in recovery subscribe replies are counted separately",
            "publications_by_channel": {c: {"live_pushes": collector.live_publication_counts.get(c, 0),
                "recovered_publications": len(collector.recovery_publications.get(c, []) or [])} for c in CHANNELS},
            "market_events": collector.market_events,
            "other_channel_pushes": collector.other_pushes,
            "max_orderbook_silence_seconds": None if no_ob else round(overall_max_silence, 3),
            "max_orderbook_silence_local_receive_seconds": None if no_ob else round(overall_max_silence, 3),
            "max_orderbook_interpublication_gap_seconds": (
                None if no_ob or max_interpublication_gap is None else round(max_interpublication_gap, 3)
            ),
            "trailing_orderbook_silence": trailing_silence,
            "max_orderbook_silence_event_time_seconds": None if no_event_silence else round(collector.max_ob_event_silence, 3),
            "max_orderbook_silence_note": (
                "overall max includes the separate trailing tail; inter-publication gaps exclude it"
                if not no_ob else
                "N/A: no orderbook publication was received; see orderbook_no_publication_evidence"
            ),
            "orderbook_no_publication_evidence": no_ob_evidence,
            "silence_gap_distribution": {basis: (None if (no_ob if basis == "local_receive_time" else no_event_silence) else
                {"over_5_seconds": sum(1 for x in collector.orderbook_silence_gaps if x["basis"] == basis and x["seconds"] > 5),
                "over_10_seconds": sum(1 for x in collector.orderbook_silence_gaps if x["basis"] == basis and x["seconds"] > 10),
                "over_20_seconds": sum(1 for x in collector.orderbook_silence_gaps if x["basis"] == basis and x["seconds"] > 20)})
                for basis in ("local_receive_time", "event_time")},
            "silence_gaps": collector.orderbook_silence_gaps,
            "interpublication_gap_count": len(interpublication_gaps),
            "interpublication_gap_over_protocol_threshold": (
                None if no_ob else any(gap["seconds"] > MAX_AGE_SECONDS for gap in interpublication_gaps)
            ),
            "trailing_silence_over_protocol_threshold": (
                None if no_ob else bool(trailing_silence and trailing_silence["over_protocol_threshold"])
            ),
            "silent_gap_over_protocol_threshold": (
                None if no_ob else bool(
                    any(gap["seconds"] > MAX_AGE_SECONDS for gap in interpublication_gaps)
                    or (trailing_silence and trailing_silence["over_protocol_threshold"])
                )
            ),
            "silence_threshold_seconds": MAX_AGE_SECONDS,
            "duplicate_publications_suppressed": collector.duplicate_publications,
            "duplicate_hash_conflicts": collector.duplicate_hash_conflicts,
            "publications_without_offset": collector.publications_without_offset,
        },
        "protocol_diagnostics": {
            "centrifugo_push_frames_received": collector.protocol_push_frames,
            "push_frames_by_channel": collector.push_frames_by_channel,
            "push_frames_missing_channel": collector.push_frames_missing_channel,
            "push_frames_missing_pub_object": collector.push_frames_missing_pub,
            "publications_missing_data": collector.publications_missing_data,
            "publication_data_types": collector.publication_data_types,
            "publication_data_keys_by_channel": collector.publication_data_keys_by_channel,
            "orderbook_absence_assessment": absence_assessment,
            "interpretation": "If orderbook channel count is zero, no orderbook push envelope was observed. "
                "If orderbook envelopes exist but valid pushes are zero, inspect their data keys/types and "
                "orderbook invalid/event/symbol counters to identify parser or payload-shape mismatch. "
                "Bitpin documents orderbook pushes as change-driven, so zero pushes alone does not prove a parser bug.",
        },
        "interpretation": {
            "pushes_carry_full_book": (full_books == len(collector.ob_pushes)
                                       if collector.ob_pushes else None),
            "pushes_with_both_sides": full_books,
            "orderbook_pushes_total": ob_total,
            "bids_arrived_sorted_all": all(p["book"]["bids_arrived_sorted"]
                                           for p in collector.ob_pushes) if collector.ob_pushes else None,
            "asks_arrived_sorted_all": all(p["book"]["asks_arrived_sorted"]
                                           for p in collector.ob_pushes) if collector.ob_pushes else None,
            "book_problems": problem_counts,
            "rest_vs_websocket": reconcile,
            "rest_start_vs_rest_end": rest_start_vs_end,
            "note": "each push is compared as a whole book; no incremental-delta format was "
                    "observed or assumed",
        },
        "timestamps_and_sequence": {
            "exchange_time_field": "event_time (ISO-8601, from the SDK parser)",
            "pushes_with_parsable_event_time": sum(1 for p in collector.ob_pushes
                                                    if p["event_time"] is not None),
            "event_time_non_decreasing": monotonic,
            "receive_minus_event_time_seconds": latency,
            "channel_offsets_seen": len(collector.pub_offsets),
            "continuity_basis_by_channel": {c: ("publication_offsets_checked" if collector.live_publication_counts.get(c, 0) > 0 else "no_publications_received_cursor_only") for c in CHANNELS},
            "duplicate_publications_suppressed": collector.duplicate_publications,
            "publications_without_offset": collector.publications_without_offset,
            "exactly_once_scope": "local duplicate suppression by channel/epoch/offset; does not prove upstream exactly-once delivery",
            "channel_offsets_note": "Centrifugo offsets are positions in the observed channel stream, not exchange sequence numbers; continuity does not prove completeness from the matching engine",
            "offset_contiguity_policy": "strict +1 continuity is checked conservatively based on the observed sample; this diagnostic has not established that exact increments are an official Bitpin guarantee",
            "offset_state": collector.offset_state,
            "offset_issues": collector.offset_issues,
            "exchange_sequence_candidates": collector.sequence_candidates,
            "exchange_sequence_present": len(collector.sequence_candidates) > 0,
        },
        "recovery_test": {
            "disconnect_gap_seconds": RECOVERY_GAP_SECONDS,
            "recovery_session_seconds": RECOVERY_TEST_SECONDS,
            "positions_used": collector.recovery_positions or {},
            "requests_sent": collector.recovery_requested,
            "subscription_results": collector.recovery_results,
            "per_channel": recovery_by_channel,
            "recovered_publications": collector.recovery_publications,
            "subscription_history": collector.subscription_history,
            "last_channel_offsets": collector.last_offsets,
            "recovery_verified": recovery_status,
            "recovery_reasons_if_no": recovery_reasons,
            "recovery_verified_by_channel": channel_recovery_statuses,
            "recovery_basis": recovery_basis,
            "recovery_status_values": (
                "YES = every tested channel replayed publications; PARTIAL = at least one channel "
                "replayed but another did not, or channel outcomes are mixed; NOT_EXERCISED = all "
                "channels confirmed recovered=true with nothing to replay; NO = no channel recovery verified"
            ),
            "intentional_disconnect_is_test_created_gap": True,
            "offset_issue_origins": collector.offset_issues,
            "offset_issues": collector.offset_issues,
            "note": "recovered=true is the positive server acknowledgement; channel offsets are Centrifugo positions, not exchange sequence numbers."
        },
        "freshness_verified": "NOT_VERIFIED",
        "event_time_checks": {
            "format_order_latency_result": "CHECKED" if collector.ob_pushes else "NOT_EVALUABLE",
            "event_time_non_decreasing": monotonic,
            "receive_minus_event_time_seconds": latency,
            "provenance": "UNVERIFIED",
            "reasons": freshness_reasons,
        },
        "freshness_reasons_if_no": freshness_reasons,
        "freshness_scope": "event_time provenance is undocumented; heartbeat proves connection liveness only",
        "arbitrage_data_usable": usable,
        "arbitrage_data_usable_reasons_if_no": usable_reasons,
        "arbitrage_data_usable_reason_groups": {
            "exchange_sequence": [x for x in usable_reasons if "sequence" in x],
            "event_time_provenance": [x for x in usable_reasons if "event_time" in x],
            "continuity_and_recovery": [x for x in usable_reasons if "continuity" in x or "offset" in x],
            "no_orderbook_activity_in_window": [x for x in usable_reasons if "no orderbook pushes" in x],
            "other_data_quality": [x for x in usable_reasons if not ("sequence" in x or "event_time" in x or "continuity" in x or "offset" in x or "no orderbook pushes" in x)],
        },
        "errors": collector.errors,
    }
    return report


# ----------------------------------------------------------------------------- I/O

def fetch_rest_snapshot(url, log, now_fn=utc_now, opener=urllib.request.urlopen):
    """One GET. Stores the raw body unmodified. Returns a summary dict (+ 'book')."""
    summary = {"ok": False, "http_status": None, "request_started_at_utc": None,
               "received_at_utc": None, "error": None, "bids": None, "asks": None,
               "book": None, "problems": None}
    request_started = now_fn()
    request_started_monotonic = time.monotonic()
    summary["request_started_at_utc"] = iso(request_started)
    request = urllib.request.Request(url, headers={"User-Agent": "crypto-arbitrage-research/diag",
                                                   "Accept": "application/json"}, method="GET")
    try:
        with opener(request, timeout=15) as response:
            body = response.read().decode("utf-8", errors="replace")
            summary["http_status"] = getattr(response, "status", None)
            headers = getattr(response, "headers", {})
            try:
                summary["http_date_header"] = headers.get("Date")
            except Exception:
                summary["http_date_header"] = None
    except Exception as exc:  # network / HTTP errors are reported, never hidden
        summary["error"] = "%s: %s" % (type(exc).__name__, exc)
        summary["received_at_utc"] = iso(now_fn())
        summary["request_duration_seconds"] = round(time.monotonic() - request_started_monotonic, 6)
        log({"source": "rest", "request_started_at_utc": summary["request_started_at_utc"],
             "received_at_utc": summary["received_at_utc"],
             "request_duration_seconds": summary["request_duration_seconds"],
             "error": summary["error"]})
        return summary
    received = now_fn()
    summary["received_at_utc"] = iso(received)
    summary["request_duration_seconds"] = round(time.monotonic() - request_started_monotonic, 6)
    log({"source": "rest", "request_started_at_utc": summary["request_started_at_utc"],
         "received_at_utc": iso(received),
         "request_duration_seconds": summary["request_duration_seconds"],
         "http_status": summary["http_status"],
         "http_date_header": summary.get("http_date_header"),
         "response_headers": dict(headers) if hasattr(headers, "items") else {},
         "raw_body": body})
    try:
        data = json.loads(body)
    except json.JSONDecodeError as exc:
        summary["error"] = "invalid JSON: %s" % exc
        return summary
    book = normalize_book(data.get("bids") if isinstance(data, dict) else None,
                          data.get("asks") if isinstance(data, dict) else None)
    if book is None:
        summary["error"] = "unexpected orderbook structure"
        return summary
    summary.update({"ok": True, "bids": len(book["bids"]), "asks": len(book["asks"]),
                    "book": book, "problems": book_problems(book),
                    "top_bid": str(book["bids"][0][0]) if book["bids"] else None,
                    "top_ask": str(book["asks"][0][0]) if book["asks"] else None})
    return summary


def run_websocket(connect_fn, collector, duration, now_fn=utc_now, mono_fn=time.monotonic):
    """Connect, speak the Centrifugo JSON protocol, collect frames for `duration` seconds."""
    deadline = mono_fn() + duration
    try:
        conn = connect_fn()
        collector.connection_index += 1
        collector.active_connection_id = "connection_%d" % collector.connection_index
        collector.connection_active = True
        collector.orderbook_connection_active = False
        for channel in CHANNELS:
            collector.subscribed[channel] = False
    except Exception as exc:
        collector.errors.append({"stage": "ws_connect", "detail": "%s: %s" % (type(exc).__name__, exc)})
        collector.disconnects.append({"at_utc": iso(now_fn()), "reason": "connect failed"})
        collector.connection_active = False
        collector.orderbook_connection_active = False
        for channel in CHANNELS:
            collector.subscribed[channel] = False
        return
    try:
        first = collector.connect_command()
        conn.send(first)
        collector.log({"source": "ws_sent", "sent_at_utc": iso(now_fn()), "raw_frame": first})
        while mono_fn() < deadline:
            try:
                raw = conn.recv()
            except TimeoutError:
                continue
            except Exception as exc:
                name = type(exc).__name__
                if name == "WebSocketTimeoutException":
                    continue
                collector.disconnects.append({"at_utc": iso(now_fn()),
                                              "reason": "%s: %s" % (name, exc)})
                break
            if raw is None or raw == "":
                collector.disconnects.append({"at_utc": iso(now_fn()), "reason": "empty frame / closed"})
                break
            for reply in collector.handle_frame(raw, now_fn()):
                conn.send(reply)
                collector.log({"source": "ws_sent", "sent_at_utc": iso(now_fn()), "raw_frame": reply})
    finally:
        ended = now_fn()
        collector.connection_active = False
        collector.orderbook_connection_active = False
        if collector.active_connection_id is not None:
            collector.connection_ended_at[collector.active_connection_id] = ended
        try:
            conn.close()
        except Exception:
            pass


def run_websocket_resilient(connect_fn, collector, duration, retry_delay=3.0,
                            now_fn=utc_now, mono_fn=time.monotonic, sleep_fn=time.sleep):
    """Keep a bounded capture window alive across unexpected disconnects.

    Reconnects are transport retries only. They do not claim recovered continuity;
    only the separate explicit recovery handshake can establish that.
    """
    deadline = mono_fn() + duration
    attempts = 0
    while mono_fn() < deadline:
        remaining = max(0.0, deadline - mono_fn())
        if remaining <= 0:
            break
        attempts += 1
        before = len(collector.disconnects)
        run_websocket(connect_fn, collector, remaining, now_fn=now_fn, mono_fn=mono_fn)
        # run_websocket returns at deadline only on a clean timeout loop; a
        # disconnect/error is recorded and triggers a delayed reconnect.
        if mono_fn() >= deadline:
            break
        if len(collector.disconnects) == before:
            break
        collector.reconnect_attempts += 1
        collector.log({"source": "ws_reconnect", "attempt": attempts,
                       "at_utc": iso(now_fn()), "retry_delay_seconds": retry_delay,
                       "note": "transport reconnect; continuity requires a separate recovery check"})
        sleep_fn(min(retry_delay, max(0.0, deadline - mono_fn())))
    return attempts


def run_websocket_with_recovery(connect_fn, collector, initial_duration, recovery_duration,
                                disconnect_gap=RECOVERY_GAP_SECONDS, now_fn=utc_now,
                                mono_fn=time.monotonic, sleep_fn=time.sleep):
    """Run a normal subscription, disconnect deliberately, then resubscribe from saved positions."""
    run_websocket(connect_fn, collector, initial_duration, now_fn=now_fn, mono_fn=mono_fn)
    positions = collector.positions_for_recovery()
    collector.recovery_positions = positions
    collector.recovery_mode = True
    for channel in CHANNELS:
        collector.subscribed[channel] = False
    collector.intentional_disconnect_started_at = now_fn()
    collector.log({"source": "recovery_test", "event": "intentional_disconnect_complete",
                   "at_utc": iso(collector.intentional_disconnect_started_at),
                   "recovery_session": True, "gap_origin": "test_created_intentional_disconnect",
                   "disconnect_gap_seconds": disconnect_gap, "positions": positions})
    sleep_fn(disconnect_gap)
    run_websocket(connect_fn, collector, recovery_duration, now_fn=now_fn, mono_fn=mono_fn)


def live_connect():
    import websocket  # websocket-client
    return websocket.create_connection(WS_URL, timeout=1.0)


def main():
    import argparse
    global TEST_SECONDS, RECOVERY_GAP_SECONDS, RECOVERY_TEST_SECONDS
    parser = argparse.ArgumentParser(description="Bitpin public read-only REST/WebSocket diagnostic")
    parser.add_argument("--capture-seconds", type=int, default=TEST_SECONDS,
                        help="initial WebSocket capture duration (use 172800 for 48 hours)")
    parser.add_argument("--recovery-seconds", type=int, default=RECOVERY_TEST_SECONDS,
                        help="duration of the post-disconnect recovery session")
    parser.add_argument("--recovery-gap-seconds", type=int, default=RECOVERY_GAP_SECONDS,
                        help="intentional disconnect interval")
    args = parser.parse_args()
    if args.capture_seconds < 30 or args.recovery_seconds < 10 or args.recovery_gap_seconds < 1:
        parser.error("capture >=30s, recovery >=10s, and recovery gap >=1s are required")
    TEST_SECONDS = args.capture_seconds
    RECOVERY_TEST_SECONDS = args.recovery_seconds
    RECOVERY_GAP_SECONDS = args.recovery_gap_seconds
    started = utc_now()
    log_file = LOG_PATH.open("w", encoding="utf-8")

    log_lock = threading.Lock()

    def log(record):
        line = json.dumps(record, ensure_ascii=False) + "\n"
        with log_lock:
            log_file.write(line)
            log_file.flush()

    print("BITPIN PUBLIC REST + WEBSOCKET DIAGNOSTIC")
    print("MODE: READ ONLY | TRADING: DISABLED | API KEY: NOT USED")
    print("TIME UTC:", iso(started))
    print("REST RECONCILIATION: top-%d levels | fixed Lambda lookback: %.3fs | interval: %.0fs" %
          (REST_COMPARE_DEPTH, REST_STATE_LOOKBACK_SECONDS, REST_RECONCILE_INTERVAL_SECONDS))

    rest_url = REST_BASE + REST_ORDERBOOK_PATH
    rest_start = fetch_rest_snapshot(rest_url, log)
    print("REST SNAPSHOT (start):", "OK" if rest_start["ok"] else "FAILED", rest_start.get("error"))

    collector = Collector(log)
    initial_ws_finished = threading.Event()

    def synchronized_rest_probe():
        while not collector.first_orderbook_event.wait(0.1):
            if initial_ws_finished.is_set():
                collector.rest_ws_comparison = {
                    "status": "inconclusive",
                    "reason": "no valid WebSocket orderbook publication arrived during the initial session",
                }
                return
        while not initial_ws_finished.is_set():
            collector.rest_ws_comparison = perform_rest_ws_comparison(
                collector, lambda: fetch_rest_snapshot(rest_url, log))
            if initial_ws_finished.wait(REST_RECONCILE_INTERVAL_SECONDS):
                break

    # REST runs on a separate thread so its HTTP wait never blocks WebSocket receive.
    probe_thread = threading.Thread(target=synchronized_rest_probe,
                                    name="bitpin-rest-ws-reconcile", daemon=True)
    probe_thread.start()
    reconnect_attempts = run_websocket_resilient(live_connect, collector, TEST_SECONDS)
    initial_ws_finished.set()
    probe_thread.join(timeout=17.0)  # REST timeout is 15s; leave a small scheduling margin.
    if probe_thread.is_alive():
        collector.rest_ws_comparison = {
            "status": "inconclusive",
            "reason": "synchronized REST comparison did not finish within its bounded wait",
        }
    # Continue with the already-approved deliberate disconnect/recovery phase.
    positions = collector.positions_for_recovery()
    collector.recovery_positions = positions
    collector.recovery_mode = True
    for channel in CHANNELS:
        collector.subscribed[channel] = False
    collector.intentional_disconnect_started_at = utc_now()
    collector.log({"source": "recovery_test", "event": "intentional_disconnect_complete",
                   "at_utc": iso(collector.intentional_disconnect_started_at),
                   "recovery_session": True, "gap_origin": "test_created_intentional_disconnect",
                   "disconnect_gap_seconds": RECOVERY_GAP_SECONDS, "positions": positions})
    time.sleep(RECOVERY_GAP_SECONDS)
    run_websocket(live_connect, collector, RECOVERY_TEST_SECONDS)

    rest_end = fetch_rest_snapshot(rest_url, log)
    print("REST SNAPSHOT (end):", "OK" if rest_end["ok"] else "FAILED", rest_end.get("error"))

    finished = utc_now()
    report = build_report(collector, rest_start, rest_end, started, finished, TEST_SECONDS)
    REPORT_PATH.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    log_file.close()

    print("WEBSOCKET CONNECTED:", report["websocket"]["connected"])
    print("SUBSCRIPTIONS:", report["websocket"]["subscriptions"])
    print("ORDERBOOK PUSHES:", report["messages"]["orderbook_pushes_valid"],
          "| MARKET PUSHES:", report["messages"]["market_pushes"])
    print("RAW PUSH FRAMES BY CHANNEL:", report["protocol_diagnostics"]["push_frames_by_channel"])
    assessment = report["protocol_diagnostics"]["orderbook_absence_assessment"]
    if assessment is not None:
        print("ORDERBOOK ABSENCE ASSESSMENT:", assessment["label"])
    print("PUSH ENVELOPE ANOMALIES:", {
        "missing_channel": report["protocol_diagnostics"]["push_frames_missing_channel"],
        "missing_pub": report["protocol_diagnostics"]["push_frames_missing_pub_object"],
        "missing_data": report["protocol_diagnostics"]["publications_missing_data"],
    })
    print("DUPLICATES SUPPRESSED:", report["messages"]["duplicate_publications_suppressed"])
    print("TRANSPORT RECONNECT ATTEMPTS:", report["websocket"]["transport_reconnect_attempts"])
    print("FIRST PUBLICATION LATENCY (s):",
          report["websocket"]["first_publication_latency_seconds_by_channel"])
    print("ORDERBOOK INTERPUBLICATION MAX GAP (s):",
          report["messages"]["max_orderbook_interpublication_gap_seconds"])
    print("ORDERBOOK TRAILING SILENCE (s):",
          (report["messages"]["trailing_orderbook_silence"] or {}).get("seconds"))
    print("MAX ORDERBOOK SILENCE INCLUDING TRAILING (s):",
          report["messages"]["max_orderbook_silence_seconds"],
          "| OVER 30s:", report["messages"]["silent_gap_over_protocol_threshold"])
    print("EVENT_TIME PROVENANCE:", report["freshness_verified"], report["freshness_reasons_if_no"])
    print("REST/WEBSOCKET COMPARISON:", report["interpretation"]["rest_vs_websocket"].get("status"),
          report["interpretation"]["rest_vs_websocket"].get("reason"))
    print("RECOVERY VERIFIED:", report["recovery_test"]["recovery_verified"],
          report["recovery_test"]["recovery_verified_by_channel"],
          report["recovery_test"]["recovery_reasons_if_no"])
    print("ARBITRAGE DATA USABLE:", report["arbitrage_data_usable"],
          report["arbitrage_data_usable_reasons_if_no"])
    print("REPORT SAVED:", REPORT_PATH, "|", LOG_PATH)
    return 0


if __name__ == "__main__":
    sys.exit(main())
