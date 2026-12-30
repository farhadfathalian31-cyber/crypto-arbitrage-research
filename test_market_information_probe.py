import asyncio
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import market_information_probe as p


class ProbeUnitTests(unittest.TestCase):
    def test_valid_and_invalid_json(self):
        self.assertEqual(p.parse_message('{"a":1}')[0], "VALID_JSON")
        self.assertEqual(p.parse_message("not-json")[0], "INVALID_JSON")

    def test_ack_and_error_classification(self):
        self.assertEqual(p.classify_message({"type": "subscribed"}), "SUBSCRIPTION_ACK")
        self.assertEqual(p.classify_message({"type": "subscription_error"}), "SUBSCRIPTION_ERROR")

    def test_exact_and_possible_fields(self):
        data = {
            "symbol": "BTC_USDT",
            "markPrice": "123.4",
            "mark": 123,
            "funding_rate": "0.001",
            "funding": None,
            "fundingTime": 123456,
            "market": "BTC_USDT",
            "remark": "unrelated",
        }
        found = p.inspect_fields(data)
        pairs = {(x["category"], x["match_type"], x["original_field_name"]) for x in found}
        self.assertIn(("mark", "EXACT_MATCH", "markPrice"), pairs)
        self.assertIn(("mark", "POSSIBLE_MATCH", "mark"), pairs)
        self.assertIn(("funding", "EXACT_MATCH", "funding_rate"), pairs)
        self.assertIn(("funding", "POSSIBLE_MATCH", "funding"), pairs)
        self.assertFalse(any(x["original_field_name"] in ("market", "remark") for x in found))
        funding = next(x for x in found if x["original_field_name"] == "funding_rate")
        self.assertEqual(funding["associated_funding_time"], 123456)

    def test_nested_mark_and_funding_are_market_data(self):
        data = {
            "event": "update",
            "data": {
                "symbol": "BTC_USDT",
                "prices": {
                    "markPrice": "65000.5",
                    "funding": "0.0001",
                },
            },
        }
        self.assertEqual(p.classify_message(data), "MARKET_DATA")
        found = p.inspect_fields(data)
        self.assertEqual({item["category"] for item in found}, {"mark", "funding"})
        self.assertTrue(any(item["json_path"].endswith(".markPrice") for item in found))
        self.assertTrue(any(item["json_path"].endswith(".funding") for item in found))

    def test_nested_fields_inside_list_are_market_data(self):
        data = {
            "data": [
                {"symbol": "BTC_USDT", "mark_price": "65000"},
                {"symbol": "BTC_USDT", "funding_rate": "0.0001"},
            ]
        }
        self.assertEqual(p.classify_message(data), "MARKET_DATA")
        found = p.inspect_fields(data)
        self.assertEqual(len(found), 2)

    def test_numeric_validation(self):
        self.assertTrue(p._numeric_observation("1.25")["valid_positive"])
        self.assertEqual(p._numeric_observation(None)["invalid_reason"], "NULL")
        self.assertEqual(p._numeric_observation(0)["invalid_reason"], "ZERO")
        self.assertEqual(p._numeric_observation(-1)["invalid_reason"], "NEGATIVE")

    def test_new_run_does_not_overwrite_previous(self):
        with tempfile.TemporaryDirectory() as tmp:
            a = p.Probe(1, Path(tmp))
            a._record({"marker": "old"})
            b = p.Probe(1, Path(tmp))
            b._record({"marker": "new"})
            self.assertNotEqual(a.run_dir, b.run_dir)
            self.assertIn('"old"', a.raw_path.read_text())
            self.assertIn('"new"', b.raw_path.read_text())

    def test_subscription_defaults_unknown(self):
        self.assertIsNone(p.subscription_signal("UNKNOWN"))
        self.assertEqual(p.subscription_signal("SUBSCRIPTION_ACK"), "SUCCESS")
        self.assertEqual(p.subscription_signal("SUBSCRIPTION_ERROR"), "FAILED")


class MockReconnectTests(unittest.IsolatedAsyncioTestCase):
    async def test_reconnect_after_mock_disconnect(self):
        class FakeWS:
            def __init__(self, messages):
                self.messages = iter(messages)

            async def __aenter__(self):
                return self

            async def __aexit__(self, *args):
                return False

            async def send(self, value):
                self.sent = value

            async def recv(self):
                try:
                    return next(self.messages)
                except StopIteration:
                    await asyncio.sleep(0.03)
                    raise OSError("mock disconnect")

        calls = {"n": 0}

        def fake_connect(*args, **kwargs):
            calls["n"] += 1
            if calls["n"] == 1:
                class Failing:
                    async def __aenter__(self):
                        raise OSError("mock initial failure")

                    async def __aexit__(self, *args):
                        return False
                return Failing()
            return FakeWS([
                '{"type":"subscribed"}',
                '{"symbol":"BTC_USDT","data":{"markPrice":"10"}}',
            ])

        with tempfile.TemporaryDirectory() as tmp:
            probe = p.Probe(1, Path(tmp), reconnect_base=0.01, reconnect_max=0.02)
            with patch.object(p.websockets, "connect", side_effect=fake_connect):
                report = await probe.run()
            self.assertGreaterEqual(report["connection_attempts"], 2)
            self.assertGreaterEqual(report["reconnect_count"], 1)
            self.assertEqual(report["subscription_status"], "SUCCESS")
            self.assertGreaterEqual(report["messages_received"], 1)
            self.assertGreaterEqual(report["messages_with_mark_fields"], 1)


if __name__ == "__main__":
    unittest.main()
