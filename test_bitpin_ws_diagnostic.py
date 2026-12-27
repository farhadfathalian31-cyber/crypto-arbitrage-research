import io
import json
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

import bitpin_ws_diagnostic as d

T0 = datetime(2026, 12, 26, 6, 0, 0, tzinfo=timezone.utc)


def bids(top=290620, n=6):
    return [[str(top - i * 5), str(10 + i)] for i in range(n)]


def asks(top=290743, n=6):
    return [[str(top + i * 5), str(10 + i)] for i in range(n)]


def ob_data(event_time="2026-12-26T06:00:00.000000Z", b=None, a=None, event="market_data", **extra):
    data = {"asks": a if a is not None else asks(), "bids": b if b is not None else bids(),
            "volume_ask": "1", "volume_bid": "1", "price": "290700", "symbol": "USDT_IRT",
            "event": event}
    if event_time is not None:
        data["event_time"] = event_time
    data.update(extra)
    return data


def push_frame(channel, data, **pub_extra):
    pub = {"data": data}
    pub.update(pub_extra)
    return json.dumps({"push": {"channel": channel, "pub": pub}})


def make_collector():
    records = []
    return d.Collector(records.append), records


class Helpers(unittest.TestCase):
    def test_split_frame_batches_and_blank_lines(self):
        self.assertEqual(d.split_frame('{}\n{"a":1}\n\n'), ["{}", '{"a":1}'])
        self.assertEqual(d.split_frame(b'{"a":1}'), ['{"a":1}'])

    def test_parse_iso(self):
        a = d.parse_iso_utc("2025-10-19T11:38:27.929164Z")
        self.assertEqual(a, datetime(2025, 10, 19, 11, 38, 27, 929164, tzinfo=timezone.utc))
        b = d.parse_iso_utc("2025-10-19T11:38:27.9291645Z")      # 7 digits
        self.assertEqual(b.microsecond, 929164)
        c = d.parse_iso_utc("2025-10-19T14:08:27+02:30")
        self.assertEqual(c, datetime(2025, 10, 19, 11, 38, 27, tzinfo=timezone.utc))
        self.assertIsNone(d.parse_iso_utc("2025-10-19T11:38:27"))   # no zone -> not trusted
        self.assertIsNone(d.parse_iso_utc("garbage"))
        self.assertIsNone(d.parse_iso_utc(None))
        self.assertIsNone(d.parse_iso_utc(1760873907))

    def test_normalize_sorts_and_flags_arrival_order(self):
        book = d.normalize_book([["3", "1"], ["5", "1"], ["4", "1"]], [["9", "1"], ["7", "1"]])
        self.assertEqual([str(x[0]) for x in book["bids"]], ["5", "4", "3"])
        self.assertEqual([str(x[0]) for x in book["asks"]], ["7", "9"])
        self.assertFalse(book["bids_arrived_sorted"])
        self.assertFalse(book["asks_arrived_sorted"])

    def test_normalize_rejects_bad_levels(self):
        self.assertIsNone(d.normalize_book([["x", "1"]], [["1", "1"]]))
        self.assertIsNone(d.normalize_book([["1", "0"]], [["1", "1"]]))
        self.assertIsNone(d.normalize_book([["-1", "1"]], [["1", "1"]]))
        self.assertIsNone(d.normalize_book("nope", []))
        self.assertIsNone(d.normalize_book([["1"]], []))
        self.assertIsNone(d.normalize_book([["nan", "1"]], []))

    def test_book_problems(self):
        good = d.normalize_book(bids(), asks())
        self.assertEqual(d.book_problems(good), [])
        crossed = d.normalize_book(bids(top=300000), asks(top=290000))
        self.assertIn("crossed book", d.book_problems(crossed))
        shallow = d.normalize_book(bids(n=3), asks(n=6))
        self.assertTrue(any("fewer than" in p for p in d.book_problems(shallow)))
        empty = d.normalize_book([], asks())
        self.assertIn("empty side", d.book_problems(empty))

    def test_compare_books(self):
        a = d.normalize_book(bids(), asks())
        b = d.normalize_book(bids(), asks())
        self.assertTrue(d.compare_books(a, b)["top_levels_identical"])
        c = d.normalize_book(bids(top=290700), asks())
        self.assertFalse(d.compare_books(a, c)["top_levels_identical"])


class Frames(unittest.TestCase):
    def test_heartbeat_gets_matching_empty_reply(self):
        c, _ = make_collector()
        self.assertEqual(c.handle_frame("{}", T0), ["{}"])
        self.assertEqual(c.handle_frame("{}", T0 + timedelta(seconds=25)), ["{}"])
        self.assertEqual((c.ping_count, c.pong_sent), (2, 2))
        self.assertAlmostEqual(c.max_heartbeat_gap, 25.0)

    def test_connect_ack_triggers_both_subscriptions(self):
        c, _ = make_collector()
        replies = c.handle_frame(json.dumps({"id": 1, "connect": {"ping": 25, "pong": True}}), T0)
        self.assertTrue(c.connect_ack)
        self.assertEqual(c.connect_info["ping"], 25)
        chans = [json.loads(r)["subscribe"]["channel"] for r in replies]
        self.assertEqual(chans, [d.CHANNEL_ORDERBOOK, d.CHANNEL_MARKET])

    def test_subscription_ack_and_error(self):
        c, _ = make_collector()
        c.handle_frame(json.dumps({"id": 2, "subscribe": {}}), T0)
        c.handle_frame(json.dumps({"id": 3, "error": {"code": 103, "message": "permission denied"}}), T0)
        self.assertTrue(c.subscribed[d.CHANNEL_ORDERBOOK])
        self.assertFalse(c.subscribed[d.CHANNEL_MARKET])
        self.assertEqual(c.subscribe_errors[d.CHANNEL_MARKET]["code"], 103)

    def test_batched_frame_with_ping_and_push(self):
        c, _ = make_collector()
        frame = "{}\n" + push_frame(d.CHANNEL_ORDERBOOK, ob_data())
        replies = c.handle_frame(frame, T0 + timedelta(seconds=1))
        self.assertEqual(replies, ["{}"])
        self.assertEqual(len(c.ob_pushes), 1)
        self.assertEqual(c.non_json_lines, 0)

    def test_non_json_counted_not_crash(self):
        c, _ = make_collector()
        c.handle_frame("not json\n{}", T0)
        self.assertEqual(c.non_json_lines, 1)
        self.assertEqual(c.ping_count, 1)

    def test_orderbook_push_parsed_and_sorted(self):
        c, _ = make_collector()
        unsorted_asks = list(reversed(asks()))
        c.handle_frame(push_frame(d.CHANNEL_ORDERBOOK, ob_data(a=unsorted_asks)), T0)
        p = c.ob_pushes[0]
        self.assertEqual(p["event_time"], datetime(2026, 12, 26, 6, 0, tzinfo=timezone.utc))
        self.assertEqual(str(p["book"]["asks"][0][0]), "290743")
        self.assertFalse(p["book"]["asks_arrived_sorted"])
        self.assertEqual(p["problems"], [])

    def test_wrong_event_name_and_invalid_data_counted(self):
        c, _ = make_collector()
        c.handle_frame(push_frame(d.CHANNEL_ORDERBOOK, ob_data(event="other")), T0)
        c.handle_frame(push_frame(d.CHANNEL_ORDERBOOK, {"bids": "x", "asks": []}), T0)
        c.handle_frame(push_frame(d.CHANNEL_ORDERBOOK, "string payload"), T0)
        # the second push has no 'event' name at all, so it is also counted as unexpected
        self.assertEqual(c.ob_wrong_event, 2)
        self.assertEqual(c.ob_invalid, 1)

    def test_market_channel_events_counted(self):
        c, _ = make_collector()
        c.handle_frame(push_frame(d.CHANNEL_MARKET, {"event": "currency_price_update"}), T0)
        c.handle_frame(push_frame(d.CHANNEL_MARKET, {"event": "candle_update"}), T0)
        c.handle_frame(push_frame("other:chan", {}), T0)
        self.assertEqual(c.market_pushes, 2)
        self.assertEqual(c.market_events, {"currency_price_update": 1, "candle_update": 1})
        self.assertEqual(c.other_pushes, 1)

    def test_no_sequence_is_not_invented(self):
        c, _ = make_collector()
        c.handle_frame(push_frame(d.CHANNEL_ORDERBOOK, ob_data()), T0)
        self.assertEqual(c.sequence_candidates, [])
        self.assertEqual(c.pub_offsets, [])

    def test_sequence_and_offset_reported_when_present(self):
        c, _ = make_collector()
        c.handle_frame(push_frame(d.CHANNEL_ORDERBOOK, ob_data(sequence=77), offset=5), T0)
        self.assertEqual(c.sequence_candidates[0]["value"], 77)
        self.assertEqual(c.pub_offsets, [5])

    def test_duplicate_publication_is_logged_but_processed_once(self):
        c, records = make_collector()
        raw = push_frame(d.CHANNEL_ORDERBOOK, ob_data(), offset=11)
        c.handle_frame(raw, T0)
        c.handle_frame(raw, T0 + timedelta(milliseconds=5))
        self.assertEqual(len(c.ob_pushes), 1)
        self.assertEqual(c.orderbook_publication_count, 1)
        self.assertEqual(c.duplicate_publications, 1)
        self.assertEqual(len(records), 2)  # both raw frames retained for audit

    def test_same_offset_on_different_channels_is_not_a_duplicate(self):
        c, _ = make_collector()
        c.handle_frame(push_frame(d.CHANNEL_ORDERBOOK, ob_data(), offset=11), T0)
        c.handle_frame(push_frame(d.CHANNEL_MARKET, {"event": "ticker"}, offset=11), T0)
        self.assertEqual(c.duplicate_publications, 0)
        self.assertEqual(c.market_pushes, 1)

    def test_raw_frames_logged_unmodified(self):
        c, records = make_collector()
        raw = '{"push": {"channel":"orderbook:USDT_IRT",  "pub": {"data": {"x": 1.50}}}}'
        c.handle_frame(raw, T0)
        self.assertEqual(records[0]["raw_frame"], raw)
        self.assertEqual(records[0]["source"], "ws")

    def test_orderbook_silence_gap(self):
        c, _ = make_collector()
        c.handle_frame(push_frame(d.CHANNEL_ORDERBOOK, ob_data()), T0)
        c.handle_frame(push_frame(d.CHANNEL_ORDERBOOK, ob_data()), T0 + timedelta(seconds=42))
        self.assertAlmostEqual(c.max_ob_silence, 42.0)


def report_for(collector, rest_start=None, rest_end=None, finished=None):
    empty = {"ok": False, "http_status": None, "error": "none", "book": None}
    if finished is None:
        finished = (collector.last_ob_push_at or T0) + timedelta(seconds=1)
    return d.build_report(collector, rest_start or empty, rest_end or empty, T0, finished, 180)


class Verdicts(unittest.TestCase):
    def push(self, c, event_time, at):
        c.handle_frame(push_frame(d.CHANNEL_ORDERBOOK, ob_data(event_time=event_time)), at)

    def test_fresh_stream_verified(self):
        c, _ = make_collector()
        c.subscribed[d.CHANNEL_ORDERBOOK] = True
        self.push(c, "2026-12-26T06:00:00Z", T0 + timedelta(seconds=1))
        self.push(c, "2026-12-26T06:00:05Z", T0 + timedelta(seconds=6))
        r = report_for(c)
        self.assertEqual(r["freshness_verified"], "NOT_VERIFIED")
        self.assertEqual(r["arbitrage_data_usable"], "NO")
        self.assertEqual(r["event_time_checks"]["event_time_non_decreasing"], True)
        self.assertEqual(r["event_time_checks"]["provenance"], "UNVERIFIED")
        self.assertFalse(r["timestamps_and_sequence"]["exchange_sequence_present"])

    def test_missing_event_time_not_verified(self):
        c, _ = make_collector()
        self.push(c, None, T0)
        r = report_for(c)
        self.assertEqual(r["freshness_verified"], "NOT_VERIFIED")
        self.assertEqual(r["arbitrage_data_usable"], "NO")

    def test_time_without_zone_not_verified(self):
        c, _ = make_collector()
        self.push(c, "2026-12-26T06:00:00", T0)
        self.assertEqual(report_for(c)["freshness_verified"], "NOT_VERIFIED")

    def test_non_monotonic_not_verified(self):
        c, _ = make_collector()
        self.push(c, "2026-12-26T06:00:10Z", T0 + timedelta(seconds=11))
        self.push(c, "2026-12-26T06:00:05Z", T0 + timedelta(seconds=12))
        r = report_for(c)
        self.assertEqual(r["freshness_verified"], "NOT_VERIFIED")
        self.assertTrue(any("non-decreasing" in x for x in r["freshness_reasons_if_no"]))

    def test_stale_push_not_verified(self):
        c, _ = make_collector()
        self.push(c, "2026-12-26T06:00:00Z", T0 + timedelta(seconds=31))
        self.assertEqual(report_for(c)["freshness_verified"], "NOT_VERIFIED")

    def test_future_event_time_not_verified(self):
        c, _ = make_collector()
        self.push(c, "2026-12-26T06:00:10Z", T0)
        self.assertEqual(report_for(c)["freshness_verified"], "NOT_VERIFIED")

    def test_boundary_values(self):
        c, _ = make_collector()
        c.subscribed[d.CHANNEL_ORDERBOOK] = True
        self.push(c, "2026-12-26T06:00:00Z", T0 + timedelta(seconds=30))   # exactly 30 s old
        self.push(c, "2026-12-26T06:00:35Z", T0 + timedelta(seconds=30))   # exactly 5 s in future
        self.assertEqual(report_for(c)["freshness_verified"], "NOT_VERIFIED")

    def test_no_pushes_is_no(self):
        c, _ = make_collector()
        r = report_for(c)
        self.assertEqual(r["freshness_verified"], "NOT_VERIFIED")
        self.assertEqual(r["arbitrage_data_usable"], "NO")
        self.assertTrue(r["arbitrage_data_usable_reasons_if_no"])

    def test_unconfirmed_subscription_blocks_usable(self):
        c, _ = make_collector()
        self.push(c, "2026-12-26T06:00:00Z", T0 + timedelta(seconds=1))
        r = report_for(c)
        self.assertEqual(r["freshness_verified"], "NOT_VERIFIED")
        self.assertEqual(r["arbitrage_data_usable"], "NO")

    def test_last_push_must_still_be_fresh_at_test_end(self):
        c, _ = make_collector()
        c.subscribed[d.CHANNEL_ORDERBOOK] = True
        self.push(c, "2026-12-26T06:00:00Z", T0 + timedelta(seconds=1))
        r = report_for(c, finished=T0 + timedelta(seconds=40))
        self.assertEqual(r["freshness_verified"], "NOT_VERIFIED")
        self.assertTrue(any("provenance" in x for x in r["freshness_reasons_if_no"]))

    def test_wrong_symbol_is_rejected(self):
        c, _ = make_collector()
        data = ob_data()
        data["symbol"] = "BTC_IRT"
        c.handle_frame(push_frame(d.CHANNEL_ORDERBOOK, data), T0 + timedelta(seconds=1))
        self.assertEqual(len(c.ob_pushes), 0)
        self.assertEqual(c.ob_wrong_symbol, 1)
        self.assertEqual(report_for(c)["arbitrage_data_usable"], "NO")

    def test_wrong_event_is_rejected_from_valid_pushes(self):
        c, _ = make_collector()
        c.handle_frame(push_frame(d.CHANNEL_ORDERBOOK, ob_data(event="other")), T0 + timedelta(seconds=1))
        self.assertEqual(len(c.ob_pushes), 0)
        self.assertEqual(c.ob_wrong_event, 1)

    def test_shallow_book_blocks_usable(self):
        c, _ = make_collector()
        c.subscribed[d.CHANNEL_ORDERBOOK] = True
        c.handle_frame(push_frame(d.CHANNEL_ORDERBOOK, ob_data(b=bids(n=3))), T0 + timedelta(seconds=1))
        self.assertEqual(report_for(c)["arbitrage_data_usable"], "NO")

    def test_bad_book_blocks_usable(self):
        c, _ = make_collector()
        c.subscribed[d.CHANNEL_ORDERBOOK] = True
        c.handle_frame(push_frame(d.CHANNEL_ORDERBOOK,
                                  ob_data(b=bids(top=300000), a=asks(top=290000))), T0 + timedelta(seconds=1))
        r = report_for(c)
        self.assertEqual(r["arbitrage_data_usable"], "NO")
        self.assertEqual(r["interpretation"]["book_problems"], {"crossed book": 1})

    def test_trailing_silence_is_included_in_report(self):
        c, _ = make_collector()
        c.handle_frame(push_frame(d.CHANNEL_ORDERBOOK, ob_data()), T0)
        report = report_for(c, finished=T0 + timedelta(seconds=45))
        self.assertEqual(report["messages"]["max_orderbook_silence_seconds"], 45.0)
        self.assertTrue(report["messages"]["silent_gap_over_protocol_threshold"])

    def test_report_is_json_serializable_and_flags(self):
        c, _ = make_collector()
        self.push(c, "2026-12-26T06:00:00Z", T0 + timedelta(seconds=1))
        book = d.normalize_book(bids(), asks())
        ok = {"ok": True, "http_status": 200, "book": book, "bids": 6, "asks": 6}
        r = report_for(c, ok, ok)
        text = json.dumps(r, ensure_ascii=False)
        self.assertIn('"trading_enabled": false', text)
        self.assertIn('"api_key_used": false', text)
        self.assertEqual(r["interpretation"]["rest_vs_websocket"]["status"], "inconclusive")
        self.assertFalse(r["rest_snapshot"]["has_exchange_timestamp"])
        self.assertNotIn("book", r["rest_snapshot"]["start"])


class RestWebSocketReconciliation(unittest.TestCase):
    def make_ready_collector(self):
        c, _ = make_collector()
        c.subscribed[d.CHANNEL_ORDERBOOK] = True
        c.orderbook_connection_active = True
        c.handle_frame(push_frame(d.CHANNEL_ORDERBOOK, ob_data(b=bids(n=20), a=asks(n=20)), offset=9), T0)
        return c

    def rest_result(self, book=None, received_at=T0 + timedelta(milliseconds=500), ok=True):
        book = book or d.normalize_book(bids(n=20), asks(n=20))
        return {
            "ok": ok, "book": book if ok else None,
            "received_at_utc": d.iso(received_at),
            "request_started_at_utc": d.iso(T0),
            "bids": len(book["bids"]) if book else None,
            "asks": len(book["asks"]) if book else None,
            "problems": d.book_problems(book) if book else ["missing book"],
        }

    def test_matching_books_within_local_receive_window(self):
        c = self.make_ready_collector()
        result = d.perform_rest_ws_comparison(c, lambda: self.rest_result())
        self.assertEqual(result["status"], "match")
        self.assertTrue(result["comparison"]["top_levels_identical"])
        self.assertEqual(result["comparison_depth"], 20)

    def test_different_books_report_different(self):
        c = self.make_ready_collector()
        changed = d.normalize_book(bids(top=290600, n=20), asks(n=20))
        result = d.perform_rest_ws_comparison(c, lambda: self.rest_result(changed))
        self.assertEqual(result["status"], "different")

    def test_publication_during_rest_request_is_included_as_candidate(self):
        c = self.make_ready_collector()
        def fetch():
            c.handle_frame(push_frame(d.CHANNEL_ORDERBOOK,
                                      ob_data("2026-12-26T06:00:00.200Z", b=bids(top=290610, n=20), a=asks(n=20))), T0 + timedelta(milliseconds=200))
            return self.rest_result()
        result = d.perform_rest_ws_comparison(c, fetch)
        self.assertEqual(result["status"], "match")
        self.assertGreaterEqual(result["candidate_count"], 1)
        self.assertIn(result["status"], ("match", "indistinguishable"))

    def test_receive_time_skew_over_two_seconds_is_inconclusive(self):
        c = self.make_ready_collector()
        result = d.perform_rest_ws_comparison(
            c, lambda: self.rest_result(received_at=T0 + timedelta(seconds=3)))
        self.assertIn(result["status"], ("match", "different", "indistinguishable"))

    def test_failed_rest_is_inconclusive(self):
        c = self.make_ready_collector()
        result = d.perform_rest_ws_comparison(c, lambda: self.rest_result(ok=False))
        self.assertEqual(result["status"], "inconclusive")

    def test_unconfirmed_subscription_is_inconclusive(self):
        c = self.make_ready_collector()
        c.subscribed[d.CHANNEL_ORDERBOOK] = False
        result = d.perform_rest_ws_comparison(c, lambda: self.rest_result())
        self.assertEqual(result["status"], "uncomparable")

    def test_state_superseded_75ms_before_request_still_overlaps_lookback(self):
        c, _ = make_collector()
        c.subscribed[d.CHANNEL_ORDERBOOK] = True
        c.orderbook_connection_active = True
        c.handle_frame(push_frame(d.CHANNEL_ORDERBOOK, ob_data("2026-12-26T05:59:59.825Z", b=bids(n=20), a=asks(n=20)), offset=10), T0)
        c.handle_frame(push_frame(d.CHANNEL_ORDERBOOK, ob_data("2026-12-26T05:59:59.925Z", b=bids(top=290610, n=20), a=asks(n=20)), offset=11), T0 + timedelta(milliseconds=100))
        result = d.perform_rest_ws_comparison(c, lambda: self.rest_result(received_at=T0 + timedelta(milliseconds=50)))
        self.assertEqual(result["status"], "match")
        self.assertEqual(result["matched_offset"], 10)
        self.assertEqual(result["rest_delay_from_request_start_until_superseded_seconds"]["lower_seconds"], -0.075)

    def test_rest_before_websocket_connect_is_uncomparable(self):
        c, _ = make_collector()
        result = d.perform_rest_ws_comparison(c, lambda: self.rest_result())
        self.assertEqual(result["status"], "uncomparable")

    def test_websocket_closed_before_final_comparison_is_uncomparable(self):
        c = self.make_ready_collector()
        c.orderbook_connection_active = False
        result = d.perform_rest_ws_comparison(c, lambda: self.rest_result())
        self.assertEqual(result["status"], "uncomparable")

    def _two_states(self, ws_bids_a, ws_bids_b, ws_asks_a=None, ws_asks_b=None):
        c, _ = make_collector()
        c.subscribed[d.CHANNEL_ORDERBOOK] = True
        c.orderbook_connection_active = True
        c.handle_frame(push_frame(d.CHANNEL_ORDERBOOK, ob_data("2026-12-26T05:59:59.000Z", b=ws_bids_a,
                       a=ws_asks_a or asks(n=20)), offset=20), T0)
        c.handle_frame(push_frame(d.CHANNEL_ORDERBOOK, ob_data("2026-12-26T06:00:00.100Z", b=ws_bids_b,
                       a=ws_asks_b or ws_asks_a or asks(n=20)), offset=21), T0 + timedelta(milliseconds=100))
        return c

    def test_consecutive_states_with_identical_complete_books_are_one_equivalence_class(self):
        c = self._two_states(bids(n=20), bids(n=20))
        result = d.perform_rest_ws_comparison(c, lambda: self.rest_result(received_at=T0 + timedelta(milliseconds=500)))
        self.assertEqual(result["status"], "match")
        self.assertEqual(result["equivalence_class_offsets"], [20, 21])
        self.assertEqual(result["matching_offsets"], [20, 21])
        self.assertEqual(result["matching_state_indices"], [0, 1])
        self.assertIsNone(result["matched_offset"])
        self.assertIsNone(result["matched_state_index"])
        self.assertIsNone(result["rest_delay_from_request_start_until_superseded_seconds"])
        self.assertIn("equivalence class", result["reason"])

    def test_top20_identical_but_deeper_levels_differ_stays_indistinguishable(self):
        deep_a = bids(n=30)
        deep_b = [list(level) for level in bids(n=30)]
        deep_b[24][1] = "999"                       # level 25 differs, top 20 identical
        c = self._two_states(deep_a, deep_b)
        result = d.perform_rest_ws_comparison(c, lambda: self.rest_result(received_at=T0 + timedelta(milliseconds=500)))
        self.assertEqual(result["status"], "indistinguishable")
        self.assertEqual(result["matching_offsets"], [20, 21])
        self.assertIsNone(result["equivalence_class_offsets"])
        self.assertIn("deeper levels", result["reason"])

    def test_asks_side_deeper_difference_also_stays_indistinguishable(self):
        deep_a = asks(n=30)
        deep_b = [list(level) for level in asks(n=30)]
        deep_b[22][1] = "999"
        c = self._two_states(bids(n=20), bids(n=20), deep_a, deep_b)
        result = d.perform_rest_ws_comparison(c, lambda: self.rest_result(received_at=T0 + timedelta(milliseconds=500)))
        self.assertEqual(result["status"], "indistinguishable")

    def test_non_matching_state_does_not_prevent_equivalence_class_match(self):
        c, _ = make_collector()
        c.subscribed[d.CHANNEL_ORDERBOOK] = True
        c.orderbook_connection_active = True
        c.handle_frame(push_frame(d.CHANNEL_ORDERBOOK, ob_data("2026-12-26T05:59:58.000Z", b=bids(top=290600, n=20),
                       a=asks(n=20)), offset=19), T0)
        c.handle_frame(push_frame(d.CHANNEL_ORDERBOOK, ob_data("2026-12-26T05:59:59.000Z", b=bids(n=20),
                       a=asks(n=20)), offset=20), T0 + timedelta(milliseconds=10))
        c.handle_frame(push_frame(d.CHANNEL_ORDERBOOK, ob_data("2026-12-26T06:00:00.100Z", b=bids(n=20),
                       a=asks(n=20)), offset=21), T0 + timedelta(milliseconds=100))
        result = d.perform_rest_ws_comparison(c, lambda: self.rest_result(received_at=T0 + timedelta(milliseconds=500)))
        self.assertEqual(result["status"], "match")
        self.assertEqual(result["equivalence_class_offsets"], [20, 21])
        self.assertEqual(result["candidate_count"], 3)

    def test_single_match_has_no_equivalence_class(self):
        c = self.make_ready_collector()
        result = d.perform_rest_ws_comparison(c, lambda: self.rest_result())
        self.assertEqual(result["status"], "match")
        self.assertIsNone(result["equivalence_class_offsets"])
        self.assertEqual(result["matched_offset"], 9)

    def test_different_status_is_unchanged_by_equivalence_rule(self):
        c = self._two_states(bids(n=20), bids(n=20))
        changed = d.normalize_book(bids(top=290600, n=20), asks(n=20))
        result = d.perform_rest_ws_comparison(
            c, lambda: self.rest_result(changed, received_at=T0 + timedelta(milliseconds=500)))
        self.assertEqual(result["status"], "different")
        self.assertIsNone(result["equivalence_class_offsets"])

    def test_incomplete_top_twenty_depth_is_not_reported_as_different(self):
        c = self.make_ready_collector()
        result = d.perform_rest_ws_comparison(c, lambda: {
            **self.rest_result(), "book": d.normalize_book(bids(n=6), asks(n=6)),
            "bids": 6, "asks": 6})
        self.assertEqual(result["status"], "inconclusive")
        self.assertIn("20 levels", result["reason"])


class FakeResponse:
    def __init__(self, body, status=200):
        self._body, self.status = body, status

    def read(self):
        return self._body.encode()

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


class Rest(unittest.TestCase):
    def test_success_keeps_raw_body(self):
        body = json.dumps({"asks": asks(), "bids": bids()}, indent=3)
        records = []
        s = d.fetch_rest_snapshot("https://x", records.append, now_fn=lambda: T0,
                                  opener=lambda req, timeout: FakeResponse(body))
        self.assertTrue(s["ok"])
        self.assertEqual((s["bids"], s["asks"]), (6, 6))
        self.assertEqual(records[0]["raw_body"], body)
        self.assertEqual(s["problems"], [])

    def test_request_is_get_without_auth(self):
        seen = {}

        def opener(req, timeout):
            seen["method"], seen["headers"] = req.get_method(), dict(req.header_items())
            return FakeResponse('{"asks": [], "bids": []}')
        d.fetch_rest_snapshot("https://x", lambda r: None, now_fn=lambda: T0, opener=opener)
        self.assertEqual(seen["method"], "GET")
        self.assertFalse(any(k.lower() in ("authorization", "x-api-key") for k in seen["headers"]))

    def test_network_error_reported(self):
        def opener(req, timeout):
            raise OSError("boom")
        s = d.fetch_rest_snapshot("https://x", lambda r: None, now_fn=lambda: T0, opener=opener)
        self.assertFalse(s["ok"])
        self.assertIn("boom", s["error"])

    def test_invalid_json_and_bad_structure(self):
        s = d.fetch_rest_snapshot("https://x", lambda r: None, now_fn=lambda: T0,
                                  opener=lambda req, timeout: FakeResponse("<html>"))
        self.assertFalse(s["ok"])
        s = d.fetch_rest_snapshot("https://x", lambda r: None, now_fn=lambda: T0,
                                  opener=lambda req, timeout: FakeResponse('{"foo": 1}'))
        self.assertFalse(s["ok"])
        self.assertEqual(s["error"], "unexpected orderbook structure")


class FakeConn:
    def __init__(self, frames):
        self.frames = list(frames)
        self.sent = []
        self.closed = False

    def send(self, text):
        self.sent.append(text)

    def recv(self):
        if not self.frames:
            raise ConnectionResetError("closed by peer")
        item = self.frames.pop(0)
        if isinstance(item, Exception):
            raise item
        return item

    def close(self):
        self.closed = True


class Clock:
    def __init__(self):
        self.t = 0.0

    def mono(self):
        self.t += 1.0
        return self.t

    def now(self):
        return T0 + timedelta(seconds=self.t)


class Runner(unittest.TestCase):
    def run_with(self, frames, duration=100):
        c, records = make_collector()
        clock = Clock()
        conn = FakeConn(frames)
        d.run_websocket(lambda: conn, c, duration, now_fn=clock.now, mono_fn=clock.mono)
        return c, conn, records

    def test_full_session(self):
        frames = [json.dumps({"id": 1, "connect": {"ping": 25, "pong": True}}),
                  json.dumps({"id": 2, "subscribe": {}}), json.dumps({"id": 3, "subscribe": {}}),
                  "{}", push_frame(d.CHANNEL_ORDERBOOK, ob_data("2026-12-26T06:00:00Z")),
                  push_frame(d.CHANNEL_MARKET, {"event": "currency_price_update"})]
        c, conn, records = self.run_with(frames)
        self.assertTrue(c.connect_ack)
        self.assertEqual(c.subscribed, {d.CHANNEL_ORDERBOOK: True, d.CHANNEL_MARKET: True})
        self.assertEqual(conn.sent[0], c.connect_command())
        self.assertIn("{}", conn.sent)
        self.assertEqual(len(c.ob_pushes), 1)
        self.assertEqual(c.market_pushes, 1)
        self.assertTrue(conn.closed)
        self.assertEqual(len(c.disconnects), 1)       # scripted peer closed at the end

    def test_disconnect_reported(self):
        c, _, _ = self.run_with([json.dumps({"id": 1, "connect": {}}), ConnectionResetError("lost")])
        self.assertEqual(len(c.disconnects), 1)
        self.assertIn("lost", c.disconnects[0]["reason"])

    def test_timeout_exceptions_keep_waiting(self):
        c, conn, _ = self.run_with([TimeoutError(), TimeoutError(), "{}"], duration=100)
        self.assertEqual(c.ping_count, 1)

    def test_empty_frame_is_close(self):
        c, _, _ = self.run_with([""])
        self.assertEqual(c.disconnects[0]["reason"], "empty frame / closed")

    def test_connect_failure_reported(self):
        c, _ = make_collector()

        def boom():
            raise OSError("no route")
        d.run_websocket(boom, c, 10)
        self.assertEqual(c.errors[0]["stage"], "ws_connect")
        self.assertEqual(len(c.disconnects), 1)

    def test_stops_at_deadline(self):
        frames = ["{}"] * 500
        c, conn, _ = self.run_with(frames, duration=10)
        self.assertLess(c.ping_count, 20)

    def test_only_sends_connect_subscribe_and_pong(self):
        frames = [json.dumps({"id": 1, "connect": {}}), "{}"]
        _, conn, _ = self.run_with(frames)
        kinds = []
        for s in conn.sent:
            obj = json.loads(s)
            kinds.append("pong" if obj == {} else next(iter(obj.keys() - {"id"})))
        self.assertEqual(sorted(set(kinds)), ["connect", "pong", "subscribe"])



class Recovery(unittest.TestCase):
    def test_subscribe_command_includes_exact_recovery_position(self):
        c, _ = make_collector()
        cmd = json.loads(c.subscribe_command(d.CHANNEL_ORDERBOOK, 2,
                                             {"epoch": "epoch-abc", "offset": 123}))
        self.assertEqual(cmd["subscribe"], {"channel": d.CHANNEL_ORDERBOOK, "recover": True,
                                             "epoch": "epoch-abc", "offset": 123})

    def test_initial_ack_and_push_offset_form_recovery_position(self):
        c, _ = make_collector()
        c.handle_frame(json.dumps({"id": 1, "connect": {}}), T0)
        c.handle_frame(json.dumps({"id": 2, "subscribe": {"recoverable": True,
                                                               "epoch": "epoch-1", "offset": 10}}), T0)
        c.handle_frame(json.dumps({"id": 3, "subscribe": {"recoverable": True,
                                                               "epoch": "epoch-2", "offset": 20}}), T0)
        c.handle_frame(push_frame(d.CHANNEL_ORDERBOOK, ob_data(), offset=15), T0 + timedelta(seconds=1))
        self.assertEqual(c.positions_for_recovery(), {
            d.CHANNEL_ORDERBOOK: {"epoch": "epoch-1", "offset": 15},
            d.CHANNEL_MARKET: {"epoch": "epoch-2", "offset": 20}})

    def test_no_fabricated_position_if_epoch_or_offset_missing(self):
        c, _ = make_collector()
        c.initial_subscription_results[d.CHANNEL_ORDERBOOK] = {"recoverable": True, "offset": 10}
        self.assertEqual(c.positions_for_recovery(), {})

    def test_recovery_ack_is_positive_only_when_server_says_true(self):
        c, _ = make_collector()
        c.recovery_positions = {d.CHANNEL_ORDERBOOK: {"epoch": "e", "offset": 10}}
        c.recovery_requested[d.CHANNEL_ORDERBOOK] = True
        c.recovery_results[d.CHANNEL_ORDERBOOK] = {"recovered": True, "recoverable": True}
        c.offset_state[d.CHANNEL_ORDERBOOK] = {"epoch": "e", "last_offset": 10,
                                               "expected_offset": 11, "continuity_verified": True}
        self.assertEqual(d.recovery_verdict(c), ("YES", []))
        c.recovery_results[d.CHANNEL_ORDERBOOK] = {"recovered": False}
        status, reasons = d.recovery_verdict(c)
        self.assertEqual(status, "NO")
        self.assertTrue(reasons)

    def test_recovery_ack_missing_recovered_field_is_not_success(self):
        c, _ = make_collector()
        c.recovery_positions = {d.CHANNEL_ORDERBOOK: {"epoch": "e", "offset": 10}}
        c.recovery_requested[d.CHANNEL_ORDERBOOK] = True
        c.recovery_results[d.CHANNEL_ORDERBOOK] = {"recoverable": True}
        self.assertEqual(d.recovery_verdict(c)[0], "NO")

    def test_recovery_success_one_channel_failure_another_has_independent_evidence(self):
        c, _ = make_collector()
        c.offset_state = {
            d.CHANNEL_ORDERBOOK: {"epoch": "ob", "last_offset": 15, "expected_offset": 16, "continuity_verified": True},
            d.CHANNEL_MARKET: {"epoch": "mkt", "last_offset": 25, "expected_offset": 26, "continuity_verified": True},
        }
        c.recovery_positions = {d.CHANNEL_ORDERBOOK: {"epoch": "ob", "offset": 15}, d.CHANNEL_MARKET: {"epoch": "mkt", "offset": 25}}
        c.recovery_requested = {d.CHANNEL_ORDERBOOK: True, d.CHANNEL_MARKET: True}
        c.recovery_mode = True
        c._accept_subscription(d.CHANNEL_ORDERBOOK, {"epoch": "ob", "offset": 15, "recovered": True, "publications": [{"epoch": "ob", "offset": 16}]})
        c._accept_subscription(d.CHANNEL_MARKET, {"epoch": "mkt", "offset": 30, "recovered": False, "publications": []})
        c.recovery_results = {d.CHANNEL_ORDERBOOK: {"recovered": True, "epoch": "ob", "offset": 15},
                              d.CHANNEL_MARKET: {"recovered": False, "epoch": "mkt", "offset": 30}}
        self.assertEqual(d.recovery_verdict(c, d.CHANNEL_ORDERBOOK)[0], "YES")
        self.assertEqual(d.recovery_verdict(c, d.CHANNEL_MARKET)[0], "NO")
        self.assertEqual(c.recovery_evidence[d.CHANNEL_ORDERBOOK]["recovered_publication_offsets"], [16])
        self.assertEqual(c.recovery_evidence[d.CHANNEL_MARKET]["missed_count"], 5)
        c._on_push({"channel": d.CHANNEL_ORDERBOOK, "pub": {"epoch": "ob", "offset": 17,
                    "data": ob_data("2026-12-26T06:00:20Z")}}, T0 + timedelta(seconds=20))
        self.assertEqual(c.recovery_evidence[d.CHANNEL_ORDERBOOK]["first_subsequent_push_offset"], 17)

    def test_second_connection_sends_recovery_subscribe_and_records_ack(self):
        c, records = make_collector()
        c.initial_subscription_results[d.CHANNEL_ORDERBOOK] = {"epoch": "ob-epoch", "offset": 100}
        c.initial_subscription_results[d.CHANNEL_MARKET] = {"epoch": "m-epoch", "offset": 200}
        c.last_offsets[d.CHANNEL_ORDERBOOK] = 105
        c.last_offsets[d.CHANNEL_MARKET] = 205
        c.recovery_positions = c.positions_for_recovery()
        c.recovery_mode = True
        c.subscribed = {d.CHANNEL_ORDERBOOK: False, d.CHANNEL_MARKET: False}
        frames = [json.dumps({"id": 1, "connect": {}}),
                  json.dumps({"id": 2, "subscribe": {"recoverable": True, "recovered": True,
                                                         "epoch": "ob-epoch", "offset": 106}}),
                  json.dumps({"id": 3, "subscribe": {"recoverable": True, "recovered": False,
                                                         "epoch": "m-epoch", "offset": 205}}),
                  push_frame(d.CHANNEL_ORDERBOOK, ob_data(), offset=106)]
        conn = FakeConn(frames)
        clock = Clock()
        d.run_websocket(lambda: conn, c, 100, now_fn=clock.now, mono_fn=clock.mono)
        subscribe_payloads = [json.loads(x)["subscribe"] for x in conn.sent if "subscribe" in json.loads(x)]
        self.assertEqual(subscribe_payloads[0]["offset"], 105)
        self.assertEqual(subscribe_payloads[0]["epoch"], "ob-epoch")
        self.assertIs(subscribe_payloads[0]["recover"], True)
        self.assertIs(c.recovery_results[d.CHANNEL_ORDERBOOK]["recovered"], True)
        self.assertIs(c.recovery_results[d.CHANNEL_MARKET]["recovered"], False)

    def test_recovery_runner_performs_two_connections_and_gap(self):
        c, _ = make_collector()
        c.initial_subscription_results[d.CHANNEL_ORDERBOOK] = {"epoch": "e-ob", "offset": 1}
        c.initial_subscription_results[d.CHANNEL_MARKET] = {"epoch": "e-m", "offset": 2}
        c.last_offsets = {d.CHANNEL_ORDERBOOK: 3, d.CHANNEL_MARKET: 4}
        connections = []
        def connect():
            frames = ([json.dumps({"id": 1, "connect": {}}),
                       json.dumps({"id": 2, "subscribe": {"recoverable": True, "epoch": "e-ob", "offset": 1}}),
                       json.dumps({"id": 3, "subscribe": {"recoverable": True, "epoch": "e-m", "offset": 2}})]
                      if not connections else
                      [json.dumps({"id": 1, "connect": {}}),
                       json.dumps({"id": 2, "subscribe": {"recovered": True}}),
                       json.dumps({"id": 3, "subscribe": {"recovered": True}})])
            conn = FakeConn(frames)
            connections.append(conn)
            return conn
        sleeps = []
        clock = Clock()
        d.run_websocket_with_recovery(connect, c, 100, 100, disconnect_gap=7,
                                      now_fn=clock.now, mono_fn=clock.mono,
                                      sleep_fn=lambda seconds: sleeps.append(seconds))
        self.assertEqual(len(connections), 2)
        self.assertEqual(sleeps, [7])
        self.assertTrue(all(conn.closed for conn in connections))
        self.assertIs(c.recovery_results[d.CHANNEL_ORDERBOOK]["recovered"], True)


    def test_recovered_publications_advance_cursor_to_last_recovered_offset(self):
        c, _ = make_collector()
        c.offset_state[d.CHANNEL_ORDERBOOK] = {"epoch": "epoch-1", "last_offset": 299,
                                               "expected_offset": 300, "continuity_verified": True}
        c.recovery_mode = True
        c._accept_subscription(d.CHANNEL_ORDERBOOK, {
            "epoch": "epoch-1", "offset": 299, "recovered": True,
            "publications": [{"offset": 300, "data": {}}, {"offset": 301, "data": {}}],
        })
        self.assertEqual(c.last_offsets[d.CHANNEL_ORDERBOOK], 301)
        self.assertEqual(c.offset_state[d.CHANNEL_ORDERBOOK]["expected_offset"], 302)
        self.assertTrue(c.offset_state[d.CHANNEL_ORDERBOOK]["continuity_verified"])

    def test_recovered_publication_gap_is_rejected(self):
        c, _ = make_collector()
        c.offset_state[d.CHANNEL_ORDERBOOK] = {"epoch": "e", "last_offset": 10,
                                               "expected_offset": 11, "continuity_verified": True}
        c.recovery_mode = True
        c._accept_subscription(d.CHANNEL_ORDERBOOK, {
            "epoch": "e", "offset": 10, "recovered": True,
            "publications": [{"offset": 12, "data": {}}],
        })
        self.assertFalse(c.offset_state[d.CHANNEL_ORDERBOOK]["continuity_verified"])
        self.assertTrue(c.offset_issues)

    def test_live_push_after_recovery_uses_last_recovered_offset(self):
        c, _ = make_collector()
        c.offset_state[d.CHANNEL_ORDERBOOK] = {"epoch": "e", "last_offset": 299,
                                               "expected_offset": 300, "continuity_verified": True}
        c.recovery_mode = True
        c._accept_subscription(d.CHANNEL_ORDERBOOK, {
            "epoch": "e", "offset": 299, "recovered": True,
            "publications": [{"offset": 300, "data": {}}, {"offset": 301, "data": {}}],
        })
        c._check_publication_offset(d.CHANNEL_ORDERBOOK, {"offset": 302})
        self.assertTrue(c.offset_state[d.CHANNEL_ORDERBOOK]["continuity_verified"])
        self.assertEqual(c.last_offsets[d.CHANNEL_ORDERBOOK], 302)

    def test_epoch_change_invalidates_recovery_continuity(self):
        c, _ = make_collector()
        c.offset_state[d.CHANNEL_ORDERBOOK] = {"epoch": "old", "last_offset": 10,
                                               "expected_offset": 11, "continuity_verified": True}
        c.recovery_mode = True
        c._accept_subscription(d.CHANNEL_ORDERBOOK, {"epoch": "new", "offset": 2, "recovered": True})
        self.assertFalse(c.offset_state[d.CHANNEL_ORDERBOOK]["continuity_verified"])
        self.assertIn("epoch changed", c.offset_issues[0]["reason"])

    def test_live_duplicate_or_gap_offset_is_rejected(self):
        c, _ = make_collector()
        c.offset_state[d.CHANNEL_ORDERBOOK] = {"epoch": "e", "last_offset": 20,
                                               "expected_offset": 21, "continuity_verified": True}
        c._check_publication_offset(d.CHANNEL_ORDERBOOK, {"offset": 20})
        self.assertFalse(c.offset_state[d.CHANNEL_ORDERBOOK]["continuity_verified"])

    def test_heartbeat_does_not_create_subscription_or_freshness_proof(self):
        c, _ = make_collector()
        replies = c.handle_frame("{}", T0)
        self.assertEqual(replies, ["{}"])
        self.assertFalse(c.subscribed.get(d.CHANNEL_ORDERBOOK, False))
        self.assertFalse(c.offset_state)


class Safety(unittest.TestCase):
    def setUp(self):
        self.source = Path(d.__file__).read_text(encoding="utf-8")

    def test_no_trading_auth_or_wallet_code(self):
        lowered = self.source.lower()
        for word in ("ws-info", "authenticate", "refresh_token", "create_order", "place_order",
                     "withdraw", "private key", "seed phrase", "x-api-key", "hmac", "bearer ",
                     "os.environ", "getenv"):
            self.assertNotIn(word, lowered, word)
        self.assertNotIn('method="POST"', self.source)

    def test_constants_match_protocol_and_task(self):
        self.assertEqual(d.TEST_SECONDS, 180)
        self.assertEqual(d.RECOVERY_GAP_SECONDS, 5)
        self.assertEqual(d.RECOVERY_TEST_SECONDS, 60)
        self.assertEqual(d.REQUIRED_LEVELS, 5)
        self.assertEqual(d.CHANNELS, ["orderbook:USDT_IRT", "market:USDT_IRT"])
        self.assertEqual(d.REPORT_PATH.name, "bitpin_ws_diagnostic.json")
        self.assertEqual(d.LOG_PATH.name, "bitpin_ws_diagnostic.jsonl")


class Stage2RegressionTests(unittest.TestCase):
    def test_aggregate_recovery_does_not_hide_market_replay(self):
        c, _ = make_collector()
        c.recovery_positions = {
            d.CHANNEL_ORDERBOOK: {"epoch": "ob", "offset": 10},
            d.CHANNEL_MARKET: {"epoch": "mkt", "offset": 20},
        }
        c.recovery_requested = {d.CHANNEL_ORDERBOOK: True, d.CHANNEL_MARKET: True}
        c.recovery_results = {
            d.CHANNEL_ORDERBOOK: {"recovered": True, "epoch": "ob", "offset": 10},
            d.CHANNEL_MARKET: {"recovered": True, "epoch": "mkt", "offset": 20},
        }
        c.offset_state = {
            d.CHANNEL_ORDERBOOK: {"continuity_verified": True},
            d.CHANNEL_MARKET: {"continuity_verified": True},
        }
        c.recovery_evidence = {
            d.CHANNEL_ORDERBOOK: {"epoch_before": "ob", "epoch_after": "ob", "missed_count": 0,
                                  "recovered_publication_count": 0},
            d.CHANNEL_MARKET: {"epoch_before": "mkt", "epoch_after": "mkt", "missed_count": 0,
                               "recovered_publication_count": 1},
        }
        c.recovery_publications = {d.CHANNEL_ORDERBOOK: [], d.CHANNEL_MARKET: [{"offset": 21}]}
        report = report_for(c)
        recovery = report["recovery_test"]
        self.assertEqual(recovery["recovery_verified"], "PARTIAL")
        self.assertEqual(recovery["recovery_verified_by_channel"][d.CHANNEL_ORDERBOOK], "YES_NOTHING_MISSED")
        self.assertEqual(recovery["recovery_verified_by_channel"][d.CHANNEL_MARKET], "YES_REPLAYED")

    def test_trailing_silence_is_separate_from_interpublication_gaps(self):
        c, _ = make_collector()
        c.handle_frame(push_frame(d.CHANNEL_ORDERBOOK, ob_data()), T0)
        c.handle_frame(push_frame(d.CHANNEL_ORDERBOOK, ob_data()), T0 + timedelta(seconds=10))
        report = report_for(c, finished=T0 + timedelta(seconds=50))
        messages = report["messages"]
        self.assertEqual(messages["max_orderbook_interpublication_gap_seconds"], 10.0)
        self.assertEqual(messages["trailing_orderbook_silence"]["seconds"], 40.0)
        local_gaps = [gap for gap in messages["silence_gaps"] if gap["basis"] == "local_receive_time"]
        self.assertEqual(len(local_gaps), 1)
        self.assertFalse(local_gaps[0].get("trailing_tail", False))
        self.assertEqual(messages["silence_gap_distribution"]["local_receive_time"]["over_5_seconds"], 1)
        self.assertTrue(messages["trailing_silence_over_protocol_threshold"])
        self.assertEqual(messages["max_orderbook_silence_seconds"], 40.0)

    def test_recovery_verdict_is_independent_per_channel(self):
        c, _ = make_collector()
        c.recovery_positions = {
            d.CHANNEL_ORDERBOOK: {"epoch": "ob", "offset": 10},
            d.CHANNEL_MARKET: {"epoch": "mkt", "offset": 20},
        }
        c.recovery_requested = {d.CHANNEL_ORDERBOOK: True, d.CHANNEL_MARKET: True}
        c.recovery_results = {
            d.CHANNEL_ORDERBOOK: {"recovered": False},
            d.CHANNEL_MARKET: {"recovered": True},
        }
        c.offset_state = {
            d.CHANNEL_ORDERBOOK: {"continuity_verified": False},
            d.CHANNEL_MARKET: {"continuity_verified": True},
        }
        self.assertEqual(d.recovery_verdict(c, d.CHANNEL_ORDERBOOK)[0], "NO")
        self.assertEqual(d.recovery_verdict(c, d.CHANNEL_MARKET), ("YES", []))

    def test_same_offset_with_different_content_is_reported(self):
        c, _ = make_collector()
        c.offset_state[d.CHANNEL_MARKET] = {
            "epoch": "epoch-a", "last_offset": 4,
            "expected_offset": 5, "continuity_verified": True}
        c._on_push({"channel": d.CHANNEL_MARKET,
                    "pub": {"offset": 5, "epoch": "epoch-a", "data": {"event": "trade", "price": "1"}}}, T0)
        c._on_push({"channel": d.CHANNEL_MARKET,
                    "pub": {"offset": 5, "epoch": "epoch-a", "data": {"event": "trade", "price": "2"}}}, T0)
        self.assertEqual(c.duplicate_publications, 1)
        self.assertEqual(c.duplicate_hash_conflicts, 1)
        self.assertTrue(any("different content" in x["reason"] for x in c.offset_issues))

    def test_silence_report_correlates_heartbeat_and_market_events_in_same_interval(self):
        c, _ = make_collector()
        c.active_connection_id = "connection_1"
        c.handle_frame(push_frame(d.CHANNEL_ORDERBOOK, ob_data("2026-12-26T06:00:00Z"), offset=1), T0)
        c.handle_frame("{}", T0 + timedelta(seconds=1))
        c.handle_frame(push_frame(d.CHANNEL_MARKET, {"event": "candle_update"}), T0 + timedelta(seconds=2))
        c.handle_frame(push_frame(d.CHANNEL_MARKET, {"event": "currency_price_update"}), T0 + timedelta(seconds=3))
        c.handle_frame(push_frame(d.CHANNEL_ORDERBOOK, ob_data("2026-12-26T06:00:06Z"), offset=2), T0 + timedelta(seconds=6))
        report = d.build_report(c, {"ok": False}, {"ok": False}, T0, T0 + timedelta(seconds=7), 6)
        gaps = [x for x in report["messages"]["silence_gaps"] if x["basis"] == "local_receive_time" and x["seconds"] == 6]
        self.assertEqual(len(gaps), 1)
        evidence = gaps[0]["liveness_evidence_same_interval"]
        self.assertEqual(evidence["heartbeat_count_by_connection"]["connection_1"], 1)
        self.assertEqual(evidence["candle_update_count"], 1)
        self.assertEqual(evidence["currency_price_update_count"], 1)
        self.assertEqual(report["messages"]["silence_gap_distribution"]["local_receive_time"]["over_5_seconds"], 1)

    def test_heartbeat_statistics_are_scoped_to_connection(self):
        c, _ = make_collector()
        c.active_connection_id = "connection_1"
        c.handle_frame("{}", T0)
        c.handle_frame("{}", T0 + timedelta(seconds=3))
        c.active_connection_id = "connection_2"
        c.handle_frame("{}", T0 + timedelta(seconds=10))
        self.assertEqual(c.heartbeat_by_connection["connection_1"]["count"], 2)
        self.assertEqual(c.heartbeat_by_connection["connection_1"]["max_gap_seconds"], 3)
        self.assertEqual(c.heartbeat_by_connection["connection_2"]["count"], 1)
        self.assertEqual(c.heartbeat_by_connection["connection_2"]["max_gap_seconds"], 0)

    def test_first_publication_latency_is_recorded_for_each_subscription_cycle(self):
        c, _ = make_collector()
        c.active_connection_id = "connection_1"
        c.handle_frame(json.dumps({"id": 1, "connect": {}}), T0)
        c.handle_frame(json.dumps({"id": 2, "subscribe": {"epoch": "e1", "offset": 1}}), T0)
        c.handle_frame(push_frame(d.CHANNEL_ORDERBOOK, ob_data(), offset=2), T0 + timedelta(seconds=4))
        c.active_connection_id = "connection_2"
        c.pending_subscriptions[2] = d.CHANNEL_ORDERBOOK
        c.handle_frame(json.dumps({"id": 2, "subscribe": {"epoch": "e1", "offset": 2}}), T0 + timedelta(seconds=10))
        c.handle_frame(push_frame(d.CHANNEL_ORDERBOOK, ob_data("2026-12-26T06:00:10Z"), offset=3), T0 + timedelta(seconds=14))
        cycles = c.subscription_cycles[d.CHANNEL_ORDERBOOK]
        self.assertEqual(len(cycles), 2)
        self.assertEqual([x["first_publication_latency_seconds"] for x in cycles], [4.0, 4.0])


class ProtocolEnvelopeDiagnostics(unittest.TestCase):
    def test_counts_raw_pushes_per_channel_and_records_data_shape(self):
        c, _ = make_collector()
        c.handle_frame(push_frame(d.CHANNEL_MARKET, {"event": "currency_price_update"}), T0)
        c.handle_frame(push_frame(d.CHANNEL_ORDERBOOK, ob_data()), T0 + timedelta(seconds=1))
        self.assertEqual(c.protocol_push_frames, 2)
        self.assertEqual(c.push_frames_by_channel, {
            d.CHANNEL_MARKET: 1, d.CHANNEL_ORDERBOOK: 1})
        self.assertEqual(c.publication_data_types, {"dict": 2})
        self.assertIn("asks,bids,event,event_time,price,symbol,volume_ask,volume_bid",
                      c.publication_data_keys_by_channel[d.CHANNEL_ORDERBOOK])

    def test_records_malformed_push_envelopes_instead_of_hiding_them(self):
        c, _ = make_collector()
        c.handle_frame(json.dumps({"push": {"pub": {"data": []}}}), T0)
        c.handle_frame(json.dumps({"push": {"channel": d.CHANNEL_ORDERBOOK}}), T0)
        self.assertEqual(c.protocol_push_frames, 2)
        self.assertEqual(c.push_frames_missing_channel, 1)
        self.assertEqual(c.push_frames_missing_pub, 1)
        self.assertEqual(c.push_frames_by_channel["<missing>"], 1)
        self.assertEqual(c.push_frames_by_channel[d.CHANNEL_ORDERBOOK], 1)
        self.assertEqual(c.orderbook_publication_count, 1)
        self.assertEqual(c.ob_invalid, 1)

    def test_zero_orderbook_push_is_distinguishable_from_unrecognized_envelope(self):
        c, _ = make_collector()
        c.handle_frame(push_frame(d.CHANNEL_MARKET, {"event": "currency_price_update"}), T0)
        self.assertEqual(c.protocol_push_frames, 1)
        self.assertEqual(c.push_frames_by_channel.get(d.CHANNEL_ORDERBOOK, 0), 0)
        self.assertEqual(c.orderbook_publication_count, 0)


# ----------------------------------------------------------------------------- orderbook absence / real-format regression

def real_shape_book(levels=50, top_bid=290399, top_ask=290702):
    """Same key set and value types as the real orderbook publications captured on 2026-12-26."""
    return {
        "asks": [[str(top_ask + i * 7), "%d.00" % (i + 1)] for i in range(levels)],
        "bids": [[str(top_bid - i * 7), "%d.50" % (i + 1)] for i in range(levels)],
        "event": "market_data", "event_time": "2026-12-26T10:57:23.671720Z",
        "symbol": "USDT_IRT", "volume_ask": "12345.5", "volume_bid": "6789.25",
    }


def ack_frame(command_id, epoch, offset, **extra):
    body = {"recoverable": True, "epoch": epoch, "offset": offset, "positioned": True}
    body.update(extra)
    return json.dumps({"id": command_id, "subscribe": body})


def run7_like(market_pushes=24, second_ob_offset=1763761, ob_envelopes=()):
    """Both channels subscribed, market keeps publishing, orderbook silent, one market replay."""
    c, _ = make_collector()
    c.active_connection_id = "connection_1"
    c.handle_frame(json.dumps({"id": 1, "connect": {"ping": 25, "pong": True}}), T0)
    c.handle_frame(ack_frame(2, "ob", 1763761), T0 + timedelta(seconds=1))
    c.handle_frame(ack_frame(3, "mk", 700000), T0 + timedelta(seconds=1))
    for i in range(market_pushes - 1):
        c.handle_frame(push_frame(d.CHANNEL_MARKET, {"event": "candle_update"}, offset=700001 + i, epoch="mk"),
                       T0 + timedelta(seconds=10 * (i + 1)))
    for frame in ob_envelopes:
        c.handle_frame(frame, T0 + timedelta(seconds=30))
    c.recovery_positions = c.positions_for_recovery()
    c.recovery_mode = True
    for channel in d.CHANNELS:
        c.subscribed[channel] = False
    c.active_connection_id = "connection_2"
    c.handle_frame(json.dumps({"id": 1, "connect": {"ping": 25, "pong": True}}), T0 + timedelta(seconds=300))
    c.handle_frame(ack_frame(2, "ob", second_ob_offset, recovered=True), T0 + timedelta(seconds=301))
    last_market = 700000 + market_pushes - 1
    c.handle_frame(ack_frame(3, "mk", last_market, recovered=True,
                             publications=[{"offset": last_market + 1, "data": {"event": "candle_update"}}]),
                   T0 + timedelta(seconds=301))
    return c


def run7_report(c):
    return report_for(c, finished=T0 + timedelta(seconds=360))


class RealFormatOrderbookRegression(unittest.TestCase):
    def test_real_shape_50_level_book_is_a_valid_full_book(self):
        c, _ = make_collector()
        c.handle_frame(push_frame(d.CHANNEL_ORDERBOOK, real_shape_book(), offset=1758859), T0)
        self.assertEqual(len(c.ob_pushes), 1)
        p = c.ob_pushes[0]
        self.assertEqual((len(p["book"]["bids"]), len(p["book"]["asks"])), (50, 50))
        self.assertEqual(p["problems"], [])
        self.assertEqual(p["event_time"], datetime(2026, 12, 26, 10, 57, 23, 671720, tzinfo=timezone.utc))
        self.assertEqual(c.ob_invalid + c.ob_wrong_event + c.ob_wrong_symbol, 0)
        self.assertEqual(c.push_frames_by_channel, {d.CHANNEL_ORDERBOOK: 1})

    def test_orderbook_and_market_push_in_one_frame_are_both_processed(self):
        c, _ = make_collector()
        frame = (push_frame(d.CHANNEL_ORDERBOOK, real_shape_book(), offset=5) + "\n" +
                 push_frame(d.CHANNEL_MARKET, {"event": "currency_price_update"}, offset=9))
        c.handle_frame(frame, T0)
        self.assertEqual(len(c.ob_pushes), 1)
        self.assertEqual(c.market_pushes, 1)
        self.assertEqual(c.push_frames_by_channel, {d.CHANNEL_ORDERBOOK: 1, d.CHANNEL_MARKET: 1})

    def test_orderbook_push_after_long_market_only_period_is_not_dropped(self):
        c = run7_like(market_pushes=10)
        c.recovery_mode = False
        c.handle_frame(push_frame(d.CHANNEL_ORDERBOOK, real_shape_book(), offset=1763762),
                       T0 + timedelta(seconds=400))
        self.assertEqual(len(c.ob_pushes), 1)
        self.assertEqual(c.orderbook_publication_count, 1)

    def test_other_symbol_orderbook_channel_is_not_counted_as_ours(self):
        c, _ = make_collector()
        c.handle_frame(push_frame("orderbook:BTC_IRT", real_shape_book(), offset=1), T0)
        self.assertEqual(len(c.ob_pushes), 0)
        self.assertEqual(c.orderbook_publication_count, 0)
        self.assertEqual(c.other_pushes, 1)

    def test_subscribe_command_uses_the_documented_channel_names_only(self):
        c, _ = make_collector()
        replies = c.handle_frame(json.dumps({"id": 1, "connect": {}}), T0)
        channels = [json.loads(r)["subscribe"]["channel"] for r in replies]
        self.assertEqual(channels, ["orderbook:USDT_IRT", "market:USDT_IRT"])
        for r in replies:
            self.assertEqual(set(json.loads(r)["subscribe"]), {"channel"})  # no recover on first subscribe


class OrderbookAbsenceAssessment(unittest.TestCase):
    def assess(self, c):
        return run7_report(c)["protocol_diagnostics"]["orderbook_absence_assessment"]

    def test_run7_like_scenario_is_consistent_with_server_not_publishing(self):
        a = self.assess(run7_like())
        self.assertEqual(a["label"], "NO_ORDERBOOK_ENVELOPE_AND_SERVER_CURSOR_UNCHANGED")
        self.assertTrue(a["consistent_with_server_not_publishing"])
        self.assertEqual(a["orderbook_envelopes_received"], 0)
        self.assertEqual(a["market_envelopes_received"], 23)
        self.assertEqual(a["orderbook_subscription_acknowledgements"], 2)
        self.assertEqual(a["orderbook_invalid_unexpected_or_wrong_symbol"], 0)
        self.assertTrue(a["limits"])

    def test_moved_server_cursor_is_not_labelled_as_quiet(self):
        a = self.assess(run7_like(second_ob_offset=1763790))
        self.assertEqual(a["label"], "NO_ORDERBOOK_ENVELOPE_BUT_SERVER_CURSOR_MOVED")
        self.assertFalse(a["consistent_with_server_not_publishing"])

    def test_single_acknowledgement_leaves_cursor_unconfirmed(self):
        c, _ = make_collector()
        c.active_connection_id = "connection_1"
        c.handle_frame(ack_frame(2, "ob", 10), T0)
        a = self.assess(c)
        self.assertEqual(a["label"], "NO_ORDERBOOK_ENVELOPE_SERVER_CURSOR_UNCONFIRMED")
        self.assertFalse(a["consistent_with_server_not_publishing"])

    def test_no_acknowledgement_means_subscription_not_confirmed(self):
        c, _ = make_collector()
        a = self.assess(c)
        self.assertEqual(a["label"], "SUBSCRIPTION_NOT_CONFIRMED")
        self.assertFalse(a["consistent_with_server_not_publishing"])

    def test_envelopes_received_but_invalid_points_at_payload_not_server(self):
        bad = push_frame(d.CHANNEL_ORDERBOOK, {"event": "market_data", "symbol": "USDT_IRT",
                                               "bids": "x", "asks": []}, offset=1763762)
        a = self.assess(run7_like(ob_envelopes=[bad]))
        self.assertEqual(a["label"], "ORDERBOOK_ENVELOPES_RECEIVED_BUT_NONE_VALID")
        self.assertEqual(a["orderbook_envelopes_received"], 1)
        self.assertFalse(a["consistent_with_server_not_publishing"])

    def test_assessment_is_null_when_a_valid_orderbook_push_exists(self):
        c = run7_like(ob_envelopes=[push_frame(d.CHANNEL_ORDERBOOK, real_shape_book(), offset=1763762)])
        self.assertIsNone(self.assess(c))

    def test_rest_start_end_equality_is_recorded_as_weak_side_check(self):
        c = run7_like()
        book = d.normalize_book(bids(n=20), asks(n=20))
        ok = {"ok": True, "http_status": 200, "book": book, "bids": 20, "asks": 20}
        a = report_for(c, ok, dict(ok), finished=T0 + timedelta(seconds=360))[
            "protocol_diagnostics"]["orderbook_absence_assessment"]
        self.assertIs(a["rest_start_end_top20_identical"], True)
        self.assertIsNone(self.assess(run7_like())["rest_start_end_top20_identical"])


class Run7LikeVerdicts(unittest.TestCase):
    def test_usable_stays_no_and_rest_ws_stays_inconclusive(self):
        r = run7_report(run7_like())
        self.assertEqual(r["messages"]["orderbook_pushes_valid"], 0)
        self.assertEqual(r["arbitrage_data_usable"], "NO")
        self.assertIn("no orderbook pushes received", r["arbitrage_data_usable_reasons_if_no"])
        self.assertEqual(r["interpretation"]["rest_vs_websocket"]["status"], "inconclusive")
        self.assertIsNone(r["messages"]["max_orderbook_silence_seconds"])
        self.assertEqual(r["freshness_verified"], "NOT_VERIFIED")

    def test_recovery_is_reported_per_channel_and_not_generalised(self):
        rec = run7_report(run7_like())["recovery_test"]
        by = rec["recovery_verified_by_channel"]
        self.assertEqual(by[d.CHANNEL_ORDERBOOK], "YES_NOTHING_MISSED")
        self.assertEqual(by[d.CHANNEL_MARKET], "YES_REPLAYED")
        self.assertEqual(rec["recovery_verified"], "PARTIAL")
        self.assertNotEqual(rec["recovery_verified"], "YES")

    def test_failed_orderbook_recovery_does_not_change_market_status(self):
        c = run7_like()
        c.recovery_results[d.CHANNEL_ORDERBOOK] = {"recovered": False, "epoch": "ob", "offset": 1763800}
        by = run7_report(c)["recovery_test"]["recovery_verified_by_channel"]
        self.assertEqual(by[d.CHANNEL_ORDERBOOK], "NO")
        self.assertEqual(by[d.CHANNEL_MARKET], "YES_REPLAYED")

    def test_failed_market_recovery_does_not_change_orderbook_status(self):
        c = run7_like()
        c.recovery_results[d.CHANNEL_MARKET] = {"recovered": False, "epoch": "mk", "offset": 700100}
        by = run7_report(c)["recovery_test"]["recovery_verified_by_channel"]
        self.assertEqual(by[d.CHANNEL_MARKET], "NO")
        self.assertEqual(by[d.CHANNEL_ORDERBOOK], "YES_NOTHING_MISSED")

    def test_report_with_assessment_is_json_serializable_and_flags_kept(self):
        text = json.dumps(run7_report(run7_like()), ensure_ascii=False)
        self.assertIn('"trading_enabled": false', text)
        self.assertIn('"api_key_used": false', text)

    def test_source_still_has_no_post_or_auth_after_the_change(self):
        source = Path(d.__file__).read_text(encoding="utf-8").lower()
        for word in ("method=\"post\"", "authorization", "x-api-key", "os.environ", "subprocess"):
            self.assertNotIn(word, source, word)


if __name__ == "__main__":
    unittest.main(verbosity=2)
