import json
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch

import market_information_probe as p


class WebSocketTimeoutException(Exception):
    """Same class name as websocket-client's timeout."""


class FakeWS:
    def __init__(self, script):
        self.script = script  # channel -> list of (opcode, bytes) or Exception
        self.queue = []
        self.sent = []

    def send(self, text):
        self.sent.append(text)
        self.queue = list(self.script.get(text, []))

    def settimeout(self, value):
        pass

    def ping(self):
        pass

    def close(self):
        pass

    def recv_data(self):
        if not self.queue:
            time.sleep(0.01)
            raise WebSocketTimeoutException()
        item = self.queue.pop(0)
        if isinstance(item, Exception):
            raise item
        return item


def text(value):
    return (p.OPCODE_TEXT, value.encode())


def run_probe(script, duration=0.2, **kwargs):
    created = []

    def connect(url):
        ws = FakeWS(script)
        created.append(ws)
        return ws

    with tempfile.TemporaryDirectory() as tmp:
        probe = p.Probe(duration, Path(tmp), connect=connect, **kwargs)
        report = probe.run()
        raw = [json.loads(line) for line in probe.raw_path.read_text().splitlines()]
        saved = json.loads(probe.report_path.read_text())
    return report, raw, saved, created


TRADE = '{"trade":{"price":"1","symbol":"BTC_USDT"}}'


class ProbeTests(unittest.TestCase):
    def test_sends_exact_plain_text_channels(self):
        _, _, _, created = run_probe({})
        self.assertEqual(sorted(s for ws in created for s in ws.sent),
                         ["BTC_USDT", "BTC_USDT_market_information"])

    def test_target_silent_control_receiving(self):
        report, raw, saved, _ = run_probe({p.CONTROL_CHANNEL: [text(TRADE)]})
        self.assertEqual(report["conclusion"], "TARGET_SILENT_CONTROL_RECEIVING")
        self.assertEqual(report["target"]["messages"], 0)
        self.assertEqual(report["control"]["messages"], 1)
        self.assertEqual(raw[0]["role"], "control")
        self.assertEqual(saved["conclusion"], report["conclusion"])

    def test_both_silent(self):
        report, raw, _, _ = run_probe({})
        self.assertEqual(report["conclusion"], "BOTH_SILENT_OR_FAILED_INCONCLUSIVE")
        self.assertEqual(raw, [])

    def test_target_data_without_ack_is_reported(self):
        msg = '{"data":[{"mark_price":"65000","funding_rate":"0.0001"}]}'
        report, _, _, _ = run_probe({p.TARGET_CHANNEL: [text(msg)]})
        self.assertEqual(report["conclusion"],
                         "TARGET_DATA_WITH_MARK_OR_FUNDING_FIELD_NAMES")
        matches = report["target"]["matches"]
        self.assertEqual(matches["$.data[].mark_price"]["first_value"], "65000")
        self.assertEqual(matches["$.data[].funding_rate"]["category"], "funding")

    def test_unknown_field_names_are_listed(self):
        report, _, _, _ = run_probe({p.TARGET_CHANNEL: [text('{"x":{"last":"1"}}')]})
        self.assertEqual(report["conclusion"],
                         "TARGET_DATA_WITHOUT_MARK_OR_FUNDING_FIELD_NAMES")
        self.assertIn("$.x.last", report["target"]["key_paths"])

    def test_plain_text_server_reply_is_kept(self):
        report, _, _, _ = run_probe({p.TARGET_CHANNEL: [text("invalid channel")]})
        self.assertEqual(report["conclusion"], "TARGET_ONLY_NON_JSON_MESSAGES")
        self.assertEqual(report["target"]["non_json_texts"], ["invalid channel"])

    def test_server_close_is_recorded_and_reconnects(self):
        close = (p.OPCODE_CLOSE, (1000).to_bytes(2, "big") + b"please reconnect")
        report, _, _, _ = run_probe({p.TARGET_CHANNEL: [close]},
                                    reconnect_base=0.02, reconnect_max=0.04)
        target = report["target"]
        self.assertGreaterEqual(target["connection_attempts"], 2)
        self.assertIn("code=1000", target["disconnects"][0]["reason"])

    def test_receive_error_is_recorded(self):
        report, _, _, _ = run_probe({p.TARGET_CHANNEL: [OSError("boom")]},
                                    reconnect_base=1.0)
        self.assertEqual(report["target"]["errors"], ["OSError: boom"])

    def test_connection_failure(self):
        def connect(url):
            raise OSError("refused")

        with tempfile.TemporaryDirectory() as tmp:
            report = p.Probe(0.1, Path(tmp), connect=connect).run()
        self.assertEqual(report["conclusion"], "TARGET_CONNECTION_FAILED")

    def test_ping_keepalive(self):
        with patch.object(p, "PING_EVERY", 0.03):
            report, _, _, _ = run_probe({})
        self.assertGreaterEqual(report["target"]["pings_sent"], 2)

    def test_new_run_does_not_overwrite_previous(self):
        with tempfile.TemporaryDirectory() as tmp:
            a, b = p.Probe(1, Path(tmp)), p.Probe(1, Path(tmp))
            self.assertNotEqual(a.run_dir, b.run_dir)


if __name__ == "__main__":
    unittest.main()
