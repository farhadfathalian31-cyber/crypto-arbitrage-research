#!/usr/bin/env python3
"""Read-only study: is USDT/IRT arbitrage between Nobitex and Bitpin profitable?

Two subcommands:
  collect  - polls the PUBLIC order-book REST endpoints of both exchanges (HTTP GET only,
             no API key, no Authorization header, no orders, no transfers) and appends
             raw top-of-book snapshots with local receive timestamps to a JSONL file.
  analyze  - offline: walks order-book depth, applies fee SCENARIOS (all UNVERIFIED) and
             writes CSV + JSON + a Markdown net-profit report.

Nothing here can trade or move funds.  Goal: PROVE OR REFUTE profitability, not to
produce attractive signals.  Every number that is not verified from an official source
is a labelled parameter (UNVERIFIED).
"""
import argparse
import csv
import json
import os
import statistics
import sys
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path

VERSION = "1.0"
BITPIN_URL = "https://api.bitpin.org/api/v1/mth/orderbook/USDT_IRT/?limit=50"
NOBITEX_URL = "https://apiv2.nobitex.ir/v3/orderbook/USDTIRT"
USER_AGENT = "ArbitrageStudy/1.0 (read-only research; public GET only)"
# Official limits found: Bitpin orderbook 60 req/min per IP; Nobitex orderbook 300 req/min
# (older official docs).  We stay far below both.
MIN_INTERVAL_SECONDS = 5.0
DEFAULT_INTERVAL_SECONDS = 15.0
MAX_BOOK_LEVELS = 50
MAX_ERROR_BODY_BYTES = 500
DIAG_HEADERS = ["Server", "Via", "CF-RAY", "Date", "Retry-After"]
# Public "what is my IP" lookup (plain GET, no credentials).  Third-party, geolocation is approximate.
RUNNER_NETWORK_URL = "https://ipinfo.io/json"

# ---- analysis constants, fixed BEFORE seeing any data -----------------------------
BUDGETS_TOMAN = [500_000, 1_000_000, 2_000_000, 4_000_000]
CAPITAL_TOMAN = 4_000_000
MAX_PAIR_SKEW_SECONDS = 5.0       # |receive(bitpin) - receive(nobitex)|
MAX_NOBITEX_AGE_SECONDS = 30.0    # receive time - Nobitex lastUpdate
MAX_CONTIGUOUS_GAP_FACTOR = 1.5  # larger timestamp gaps are not covered sampling
CONFIRM_SAMPLES = 2               # consecutive positive samples before entry
END_AFTER_NON_POSITIVE = 2
REARM_SECONDS = 300.0
UNIT_RATIO_OK = (Decimal("0.8"), Decimal("1.25"))
VERDICT_MIN_HOURS = 72 * 0.9
VERDICT_MIN_TRADES = 30
TARGET_MONTHLY_TOMAN = 4_000_000

DEFAULT_FEE_SCENARIOS = ["zero:0:0", "f0.2:0.002:0.002", "f0.35:0.0035:0.0035", "f0.5:0.005:0.005"]
DEFAULT_WITHDRAWAL_USDT = ["0", "1", "3"]
DEFAULT_TRANSFER_DELAY = 600.0

UNVERIFIED_NOTES = [
    "Trading fees of both exchanges are NOT verified from official sources: every fee is a scenario (SCENARIO_UNVERIFIED).",
    "USDT withdrawal fee Bitpin->Nobitex and transfer delay are NOT verified: scenario parameters.",
    "Price unit (toman vs rial) is not verified from official text: Nobitex/Bitpin ratio is auto-detected; absolute unit of Bitpin is assumed toman (--bitpin-unit).",
    "Bitpin REST order book carries no timestamp: freshness of the Bitpin side cannot be measured.",
    "Nobitex apiv2 may require an Iranian IP (stated in its FAQ); a non-Iranian runner can get blocked: see fetch errors.",
    "REST polling (default 15 s) cannot see opportunities shorter than the interval; durations have that resolution.",
    "Lot size, tick size, minimum order size, API latency and order-fill risk are not modelled; results are an optimistic upper bound.",
    "Rebalancing cost (moving IRT/USDT back) is not modelled.",
]


def utc_iso(epoch):
    return datetime.fromtimestamp(epoch, timezone.utc).isoformat()


def to_decimal(value):
    try:
        number = Decimal(str(value))
    except (InvalidOperation, ValueError):
        return None
    return number if number.is_finite() else None


# ------------------------------------------------------------------ collection ----
def parse_levels(raw, limit=MAX_BOOK_LEVELS):
    """[[price, amount], ...] -> [[price_str, amount_str], ...] or None when malformed."""
    if not isinstance(raw, list):
        return None
    out = []
    for row in raw[:limit]:
        if not isinstance(row, (list, tuple)) or len(row) < 2:
            return None
        p, a = to_decimal(row[0]), to_decimal(row[1])
        if p is None or a is None or p <= 0 or a <= 0:
            return None
        out.append([str(row[0]), str(row[1])])
    return out


def parse_exchange_body(name, body):
    """Return (bids, asks, extra) or raise ValueError."""
    data = json.loads(body)
    if not isinstance(data, dict):
        raise ValueError("body is not an object")
    if name == "nobitex" and data.get("status") not in (None, "ok"):
        raise ValueError("status=%r" % (data.get("status"),))
    bids, asks = parse_levels(data.get("bids")), parse_levels(data.get("asks"))
    if bids is None or asks is None or not bids or not asks:
        raise ValueError("missing or malformed bids/asks")
    extra = {}
    if name == "nobitex":
        lu = data.get("lastUpdate")
        extra["last_update_ms"] = lu if isinstance(lu, (int, float)) and not isinstance(lu, bool) else None
    return bids, asks, extra


def pick_headers(headers):
    """Diagnostic response headers; missing header or missing header object -> None (never a made-up value)."""
    out = {}
    for name in DIAG_HEADERS:
        try:
            value = headers.get(name) if headers is not None else None
        except Exception:
            value = None
        out[name] = str(value) if value is not None else None
    return out


def body_snippet(raw, limit=MAX_ERROR_BODY_BYTES):
    """At most `limit` BYTES of a response body as text; None when there is no body."""
    if raw is None:
        return None
    if isinstance(raw, str):
        raw = raw.encode("utf-8", "replace")
    return raw[:limit].decode("utf-8", "replace")


def fetch_one(name, url, timeout=15.0, opener=None):
    """HTTP GET only.  Never sends credentials."""
    opener = opener or urllib.request.urlopen
    started = time.time()
    rec = {"ok": False, "http": None, "error": None, "retry_after": None, "error_body": None,
           "response_headers": pick_headers(None),
           "request_epoch": started, "recv_epoch": None, "recv_utc": None, "duration": None}
    try:
        req = urllib.request.Request(url, method="GET", headers={"User-Agent": USER_AGENT, "Accept": "application/json"})
        with opener(req, timeout=timeout) as resp:
            body = resp.read().decode("utf-8", "replace")
            rec["http"] = getattr(resp, "status", 200)
            rec["response_headers"] = pick_headers(getattr(resp, "headers", None))
    except urllib.error.HTTPError as exc:
        rec["http"] = exc.code
        rec["error"] = "HTTP %s" % exc.code
        rec["retry_after"] = exc.headers.get("Retry-After") if exc.headers else None
        rec["response_headers"] = pick_headers(exc.headers)
        try:
            rec["error_body"] = body_snippet(exc.read(MAX_ERROR_BODY_BYTES))
        except Exception:
            rec["error_body"] = None
        rec["recv_epoch"] = time.time()
        rec["recv_utc"] = utc_iso(rec["recv_epoch"])
        rec["duration"] = round(rec["recv_epoch"] - started, 4)
        return rec
    except Exception as exc:  # network failure, timeout, DNS, TLS ...
        rec["error"] = "%s: %s" % (type(exc).__name__, str(exc)[:160])
        rec["duration"] = round(time.time() - started, 4)  # time until failure; no response was received
        return rec
    rec["recv_epoch"] = time.time()
    rec["recv_utc"] = utc_iso(rec["recv_epoch"])
    rec["duration"] = round(rec["recv_epoch"] - started, 4)
    try:
        bids, asks, extra = parse_exchange_body(name, body)
    except (ValueError, json.JSONDecodeError) as exc:
        rec["error"] = "PARSE: %s" % exc
        rec["error_body"] = body_snippet(body)
        return rec
    rec.update(extra)
    rec["bids"], rec["asks"], rec["ok"] = bids, asks, True
    return rec


def lookup_runner_network(url=RUNNER_NETWORK_URL, timeout=8.0, opener=None, clock=time.time):
    """Public egress IP/region of the machine running collect.  Plain GET, no credentials, no proxy.
    Anything missing or unparsable is reported as UNAVAILABLE / null; nothing is guessed."""
    opener = opener or urllib.request.urlopen
    result = {"status": "UNAVAILABLE", "ip": None, "country": None, "region": None, "city": None, "org": None,
              "source": url, "retrieved_utc": utc_iso(clock()),
              "note": "third-party lookup; geolocation is approximate"}
    try:
        req = urllib.request.Request(url, method="GET", headers={"User-Agent": USER_AGENT, "Accept": "application/json"})
        with opener(req, timeout=timeout) as resp:
            data = json.loads(resp.read(65536).decode("utf-8", "replace"))
    except Exception as exc:
        result["error"] = "%s: %s" % (type(exc).__name__, str(exc)[:120])
        return result
    if not isinstance(data, dict) or not isinstance(data.get("ip"), str) or not data.get("ip"):
        result["error"] = "no ip field in response"
        return result
    for key in ("ip", "country", "region", "city", "org"):
        value = data.get(key)
        result[key] = value if isinstance(value, str) and value else None
    result["status"] = "OK"
    return result


def want_runner_network(mode):
    """auto = only on GitHub Actions (the IP then belongs to GitHub, not to a person)."""
    if mode == "yes":
        return True
    if mode == "auto":
        return os.environ.get("GITHUB_ACTIONS") == "true"
    return False


def collect(args, fetcher=fetch_one, sleeper=time.sleep, clock=time.time, ip_lookup=lookup_runner_network):
    interval = max(float(args.interval), MIN_INTERVAL_SECONDS)
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    meta = {"tool": "arbitrage_profit_study", "version": VERSION, "started_utc": utc_iso(clock()),
            "interval_seconds": interval, "duration_seconds": args.duration_seconds,
            "bitpin_url": BITPIN_URL, "nobitex_url": NOBITEX_URL,
            "read_only": True, "credentials_used": False, "unverified": UNVERIFIED_NOTES}
    meta_path = Path(str(out) + ".meta.json")
    record_net = want_runner_network(getattr(args, "record_runner_network", "no"))
    meta["runner_network_recorded"] = record_net
    meta["runner_network_start"] = ip_lookup() if record_net else None
    meta["runner_network_end"] = None
    meta_path.write_text(json.dumps(meta, indent=2, ensure_ascii=False), encoding="utf-8")
    end_at = clock() + args.duration_seconds
    seq, backoff = 0, 0.0
    next_tick = clock()
    with out.open("a", encoding="utf-8") as fh, ThreadPoolExecutor(max_workers=2) as pool:
        while clock() < end_at:
            fb = pool.submit(fetcher, "bitpin", BITPIN_URL)
            fn = pool.submit(fetcher, "nobitex", NOBITEX_URL)
            rb, rn = fb.result(), fn.result()
            seq += 1
            fh.write(json.dumps({"seq": seq, "bitpin": rb, "nobitex": rn}, ensure_ascii=False) + "\n")
            fh.flush()
            if 429 in (rb.get("http"), rn.get("http")):
                ra = [float(x) for x in (rb.get("retry_after"), rn.get("retry_after")) if x and str(x).isdigit()]
                backoff = max(backoff * 2, 60.0, *ra)
            else:
                backoff = 0.0
            next_tick += interval + backoff
            delay = next_tick - clock()
            if delay > 0:
                sleeper(min(delay, max(0.0, end_at - clock())))
            else:
                next_tick = clock()
    if record_net:
        meta["runner_network_end"] = ip_lookup()
        meta["finished_utc"] = utc_iso(clock())
        meta_path.write_text(json.dumps(meta, indent=2, ensure_ascii=False), encoding="utf-8")
    print("collected %d samples -> %s" % (seq, out))
    return seq


# ---------------------------------------------------------------- depth walking ----
def norm_levels(levels, divisor, reverse):
    out = [(Decimal(p) / divisor, Decimal(a)) for p, a in levels]
    return sorted(out, key=lambda x: x[0], reverse=reverse)


def walk_buy(asks, notional):
    """Spend `notional` toman on asks (low->high).  Returns (qty, avg_price) or None if depth is short."""
    left, qty = notional, Decimal(0)
    for price, amount in asks:
        cost = price * amount
        if cost >= left:
            qty += left / price
            left = Decimal(0)
            break
        qty += amount
        left -= cost
    if left > Decimal("1e-9"):
        return None
    return qty, notional / qty


def walk_sell(bids, qty):
    """Sell `qty` USDT into bids (high->low).  Returns (notional, avg_price) or None."""
    left, got = qty, Decimal(0)
    for price, amount in bids:
        if amount >= left:
            got += left * price
            left = Decimal(0)
            break
        got += amount * price
        left -= amount
    if left > Decimal("1e-12"):
        return None
    return got, got / qty


def evaluate(asks, bids, budget, f_buy, f_sell, withdrawal_usdt=Decimal(0), sell_bids=None):
    """Buy with total outlay `budget` (fee included) on `asks`, sell on `sell_bids` (default `bids`).
    Returns dict with status 'OK' or a rejection reason."""
    sell_side = sell_bids if sell_bids is not None else bids
    notional = Decimal(budget) / (1 + f_buy)
    bought = walk_buy(asks, notional)
    if bought is None:
        return {"status": "INSUFFICIENT_DEPTH_BUY"}
    qty, avg_buy = bought
    sell_qty = qty - withdrawal_usdt
    if sell_qty <= 0:
        return {"status": "WITHDRAWAL_FEE_EXCEEDS_QUANTITY"}
    sold = walk_sell(sell_side, sell_qty)
    if sold is None:
        return {"status": "INSUFFICIENT_DEPTH_SELL"}
    gross_sell, avg_sell = sold
    proceeds = gross_sell * (1 - f_sell)
    profit = proceeds - Decimal(budget)
    return {"status": "OK", "qty": qty, "sell_qty": sell_qty, "avg_buy": avg_buy, "avg_sell": avg_sell,
            "proceeds": proceeds, "profit": profit, "net_pct": profit / Decimal(budget),
            "slip_buy": avg_buy / asks[0][0] - 1,
            "slip_sell": 1 - (gross_sell / sell_qty) / sell_side[0][0]}


# --------------------------------------------------------------------- loading ----
def load_samples(paths):
    """Load one or several JSONL files (chunks of the same study); seq is renumbered globally."""
    if isinstance(paths, (str, Path)):
        paths = [paths]
    rows = []
    for path in paths:
        with open(path, encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if line:
                    row = json.loads(line)
                    row["seq"] = len(rows) + 1
                    rows.append(row)
    return rows


def mid_of(levels):
    return (Decimal(levels["bids"][0][0]) + Decimal(levels["asks"][0][0])) / 2


def detect_nobitex_divisor(rows, bitpin_unit_divisor):
    """Median Nobitex/Bitpin mid ratio -> 1 or 10 (or None if neither fits)."""
    ratios = []
    for r in rows:
        b, n = r["bitpin"], r["nobitex"]
        if b.get("ok") and n.get("ok"):
            ratios.append(mid_of(n) / (mid_of(b) / bitpin_unit_divisor))
    if not ratios:
        return None, None
    med = statistics.median(ratios)
    if UNIT_RATIO_OK[0] <= med <= UNIT_RATIO_OK[1]:
        return Decimal(1), med
    if Decimal(8) <= med <= Decimal("12.5"):
        return Decimal(10), med
    return None, med


def prepare_pairs(rows, bitpin_div, nobitex_div):
    """Turn raw rows into validated pair records (books in toman) with a status."""
    pairs = []
    for r in rows:
        b, n = r["bitpin"], r["nobitex"]
        p = {"seq": r["seq"], "t": None, "status": "OK", "bp": None, "nb": None,
             "skew": None, "nobitex_age": None}
        if not b.get("ok") or not n.get("ok"):
            bad = "BITPIN" if not b.get("ok") else "NOBITEX"
            p["status"] = "FETCH_ERROR_" + bad
            p["detail"] = (b if not b.get("ok") else n).get("error")
            # An invalid pair keeps its place in time: receive time when a response arrived, otherwise the
            # request start time.  This only orders/positions the sample; it never makes it valid.
            ts = [x.get("recv_epoch") or x.get("request_epoch") for x in (b, n)]
            ts = [t for t in ts if t]
            p["t"] = sum(ts) / len(ts) if ts else None
            pairs.append(p)
            continue
        p["t"] = (b["recv_epoch"] + n["recv_epoch"]) / 2
        p["skew"] = abs(b["recv_epoch"] - n["recv_epoch"])
        lu = n.get("last_update_ms")
        p["nobitex_age"] = (n["recv_epoch"] - lu / 1000.0) if lu else None
        p["bp"] = {"bids": norm_levels(b["bids"], bitpin_div, True), "asks": norm_levels(b["asks"], bitpin_div, False)}
        p["nb"] = {"bids": norm_levels(n["bids"], nobitex_div, True), "asks": norm_levels(n["asks"], nobitex_div, False)}
        if p["skew"] > MAX_PAIR_SKEW_SECONDS:
            p["status"] = "PAIR_SKEW"
        elif p["nobitex_age"] is None:
            p["status"] = "NOBITEX_NO_TIMESTAMP"
        elif p["nobitex_age"] > MAX_NOBITEX_AGE_SECONDS or p["nobitex_age"] < -MAX_PAIR_SKEW_SECONDS:
            p["status"] = "NOBITEX_STALE"
        elif p["bp"]["bids"][0][0] >= p["bp"]["asks"][0][0] or p["nb"]["bids"][0][0] >= p["nb"]["asks"][0][0]:
            p["status"] = "CROSSED_BOOK"
        else:
            m1 = (p["bp"]["bids"][0][0] + p["bp"]["asks"][0][0]) / 2
            m2 = (p["nb"]["bids"][0][0] + p["nb"]["asks"][0][0]) / 2
            if not (UNIT_RATIO_OK[0] <= m2 / m1 <= UNIT_RATIO_OK[1]):
                p["status"] = "UNIT_MISMATCH"
        pairs.append(p)
    pairs.sort(key=lambda x: (x["t"] is None, x["t"] or 0))
    return pairs


# -------------------------------------------------------------------- scenarios ----
DIRECTIONS = {
    "buy_bitpin_sell_nobitex": ("bp", "nb"),
    "buy_nobitex_sell_bitpin": ("nb", "bp"),
}


class Runner:
    """One (mode, fee scenario, budget, withdrawal) combination over the sample sequence."""

    def __init__(self, mode, fee, budget, wd, transfer_delay, first_mid):
        self.mode, self.fee, self.budget, self.wd = mode, fee, Decimal(budget), Decimal(wd)
        self.delay = transfer_delay
        self.directions = ["buy_bitpin_sell_nobitex"] if mode == "all_in_bitpin" else list(DIRECTIONS)
        self.state = {d: {"run": 0, "nonpos": 0, "ep": None, "pending": False, "last_end": None} for d in self.directions}
        self.rej = {d: {} for d in self.directions}
        self.episodes, self.trades = [], []
        self.pos_samples = {d: 0 for d in self.directions}
        self.busy_until = None
        # all_in_bitpin moves the purchased USDT to Nobitex and sells it there.
        # Without a modeled return transfer/rebalance, the IRT is now at Nobitex;
        # the original Bitpin-funded cycle cannot be repeated with the same capital.
        self.capital_committed = False
        if mode == "prefunded_split":
            q = Decimal(CAPITAL_TOMAN) / 4
            self.bal = {"bp_irt": q, "nb_irt": q, "bp_usdt": q / first_mid, "nb_usdt": q / first_mid}

    def count(self, d, reason):
        self.rej[d][reason] = self.rej[d].get(reason, 0) + 1

    def _eval(self, d, pair, at_pair=None):
        buy, sell = DIRECTIONS[d]
        sell_pair = at_pair or pair
        wd = self.wd if self.mode == "all_in_bitpin" else Decimal(0)
        fb = self.fee["bp"] if buy == "bp" else self.fee["nb"]
        fs = self.fee["bp"] if sell == "bp" else self.fee["nb"]
        return evaluate(pair[buy]["asks"], None, self.budget, fb, fs, wd, sell_bids=sell_pair[sell]["bids"])

    def step(self, pair, later_pairs):
        for d in self.directions:
            st = self.state[d]
            if self.mode == "all_in_bitpin" and self.capital_committed:
                self.count(d, "CAPITAL_NOT_REBALANCED")
                self._non_positive(d, pair)
                continue
            if pair["status"] != "OK":
                self.count(d, pair["status"])
                self._non_positive(d, pair)
                continue
            res = self._eval(d, pair)
            if res["status"] != "OK":
                self.count(d, res["status"])
                self._non_positive(d, pair)
                continue
            if self.mode == "prefunded_split" and not self._has_balance(d, res):
                self.count(d, "INSUFFICIENT_BALANCE_SPLIT")
                self._non_positive(d, pair)
                continue
            if res["profit"] <= 0:
                self.count(d, "NET_NOT_POSITIVE_AFTER_COSTS")
                self._non_positive(d, pair)
                continue
            self._positive(d, pair, res, later_pairs)

    def _has_balance(self, d, res):
        buy, sell = DIRECTIONS[d]
        return self.bal[buy + "_irt"] >= self.budget and self.bal[sell + "_usdt"] >= res["sell_qty"]

    def _positive(self, d, pair, res, later):
        st = self.state[d]
        self.pos_samples[d] += 1
        st["nonpos"] = 0
        if st["run"] == 0:
            st["ep"] = {"mode": self.mode, "fee": self.fee["name"], "budget": int(self.budget), "withdrawal_usdt": str(self.wd),
                        "direction": d, "start_t": pair["t"], "end_t": pair["t"], "n_positive": 0,
                        "peak_net_pct": res["net_pct"], "min_net_pct": res["net_pct"], "confirmed": False,
                        "traded": False, "outcome": None}
        st["run"] += 1
        ep = st["ep"]
        ep["end_t"], ep["n_positive"] = pair["t"], ep["n_positive"] + 1
        ep["peak_net_pct"] = max(ep["peak_net_pct"], res["net_pct"])
        ep["min_net_pct"] = min(ep["min_net_pct"], res["net_pct"])
        if st["pending"]:
            self._execute(d, pair, later, ep)
        elif st["run"] == CONFIRM_SAMPLES and not ep["confirmed"]:
            ep["confirmed"] = True
            if st["last_end"] is not None and pair["t"] < st["last_end"] + REARM_SECONDS:
                ep["outcome"] = "REARM_COOLDOWN"
                self.count(d, "REARM_COOLDOWN")
            elif self.busy_until is not None and pair["t"] < self.busy_until:
                ep["outcome"] = "CAPITAL_IN_TRANSFER"
                self.count(d, "CAPITAL_IN_TRANSFER")
            else:
                st["pending"] = True

    def _non_positive(self, d, pair):
        st = self.state[d]
        if st["run"] == 0:
            return
        st["nonpos"] += 1
        if st["nonpos"] >= END_AFTER_NON_POSITIVE:
            self.close(d)

    def close(self, d):
        st = self.state[d]
        ep = st["ep"]
        if ep is not None:
            if ep["n_positive"] < CONFIRM_SAMPLES:
                ep["outcome"] = "SINGLE_SAMPLE_NOT_PERSISTENT"
                self.count(d, "SINGLE_SAMPLE_NOT_PERSISTENT")
            elif ep["outcome"] is None and not ep["traded"]:
                ep["outcome"] = "ENDED_BEFORE_ENTRY_SAMPLE"
                self.count(d, "ENTRY_SAMPLE_MISSING")
            ep["duration_s"] = ep["end_t"] - ep["start_t"]
            self.episodes.append(ep)
            st["last_end"] = ep["end_t"]
        st["run"], st["nonpos"], st["ep"], st["pending"] = 0, 0, None, False

    def _execute(self, d, pair, later, ep):
        """Entry at the sample AFTER confirmation (the current positive pair is that sample)."""
        st = self.state[d]
        st["pending"] = False
        res_now = self._eval(d, pair)
        sell_pair = pair
        t_exec = pair["t"]
        if self.mode == "all_in_bitpin":
            target = pair["t"] + self.delay
            seq_pairs, start = later
            sell_pair = next((q for q in seq_pairs[start:] if q["t"] is not None and q["t"] >= target and q["status"] == "OK"), None)
            if sell_pair is None:
                ep["outcome"] = "NO_VALID_SAMPLE_AFTER_TRANSFER_DELAY"
                self.count(d, "NO_VALID_SAMPLE_AFTER_TRANSFER_DELAY")
                return
            t_exec = sell_pair["t"]
        res = self._eval(d, pair, at_pair=sell_pair) if res_now["status"] == "OK" else res_now
        if res["status"] != "OK":
            ep["outcome"] = "ENTRY_" + res["status"]
            self.count(d, "ENTRY_" + res["status"])
            return
        if self.mode == "prefunded_split":
            if not self._has_balance(d, res):
                ep["outcome"] = "INSUFFICIENT_BALANCE_SPLIT"
                self.count(d, "INSUFFICIENT_BALANCE_SPLIT")
                return
            buy, sell = DIRECTIONS[d]
            self.bal[buy + "_irt"] -= self.budget
            self.bal[buy + "_usdt"] += res["qty"]
            self.bal[sell + "_usdt"] -= res["sell_qty"]
            self.bal[sell + "_irt"] += res["proceeds"]
        if self.mode == "all_in_bitpin":
            self.busy_until = t_exec
            # One transfer-out/sell cycle consumes the only modeled Bitpin-funded
            # capital. Do not reuse it until a return transfer is explicitly modeled.
            self.capital_committed = True
        ep["traded"], ep["outcome"] = True, "TRADED"
        self.trades.append({"mode": self.mode, "fee": self.fee["name"], "budget": int(self.budget),
                            "withdrawal_usdt": str(self.wd), "direction": d, "entry_t": pair["t"], "exec_t": t_exec,
                            "profit_toman": res["profit"], "net_pct": res["net_pct"],
                            "avg_buy": res["avg_buy"], "avg_sell": res["avg_sell"],
                            "slip_buy": res["slip_buy"], "slip_sell": res["slip_sell"]})

    def finish(self):
        for d in self.directions:
            self.close(d)


def calculate_coverage(pairs, interval_seconds):
    """Measure actual contiguous, valid-data coverage instead of first-to-last span.

    Adjacent samples contribute coverage only when both paired books are valid and
    their timestamp gap is no larger than 1.5x the configured polling interval.
    Larger gaps and intervals touching invalid pairs remain uncovered.
    """
    timed = sorted((p["t"], p.get("status") == "OK") for p in pairs if p.get("t") is not None)
    if len(timed) < 2:
        return {
            "wall_clock_span_hours": 0.0,
            "valid_data_coverage_hours": 0.0,
            "coverage_pct": 0.0,
            "gap_count": 0,
            "gap_seconds": 0.0,
            "longest_uncovered_interval_seconds": 0.0,
            "invalid_intervals": 0,
            "interval_seconds_expected": float(interval_seconds),
        }

    span = max(0.0, timed[-1][0] - timed[0][0])
    threshold = max(0.0, float(interval_seconds)) * MAX_CONTIGUOUS_GAP_FACTOR
    covered = 0.0
    gap_count = 0
    gap_seconds = 0.0
    invalid_intervals = 0
    longest_uncovered = 0.0
    current_uncovered = 0.0

    for (t0, ok0), (t1, ok1) in zip(timed, timed[1:]):
        delta = max(0.0, t1 - t0)
        is_gap = delta > threshold
        is_valid_interval = ok0 and ok1 and not is_gap
        if is_valid_interval:
            covered += delta
            current_uncovered = 0.0
        else:
            current_uncovered += delta
            longest_uncovered = max(longest_uncovered, current_uncovered)
            if is_gap:
                gap_count += 1
                gap_seconds += delta
            if not (ok0 and ok1):
                invalid_intervals += 1

    return {
        "wall_clock_span_hours": span / 3600.0,
        "valid_data_coverage_hours": covered / 3600.0,
        "coverage_pct": (covered / span * 100.0) if span > 0 else 0.0,
        "gap_count": gap_count,
        "gap_seconds": gap_seconds,
        "longest_uncovered_interval_seconds": longest_uncovered,
        "invalid_intervals": invalid_intervals,
        "interval_seconds_expected": float(interval_seconds),
    }


def run_all(pairs, fees, wds, delay):
    first = next((p for p in pairs if p["status"] == "OK"), None)
    if first is None:
        return []
    first_mid = (first["bp"]["bids"][0][0] + first["bp"]["asks"][0][0]) / 2
    runners = []
    for fee in fees:
        for budget in BUDGETS_TOMAN:
            runners.append(Runner("prefunded_ideal", fee, budget, 0, delay, first_mid))
            runners.append(Runner("prefunded_split", fee, budget, 0, delay, first_mid))
            for wd in wds:
                runners.append(Runner("all_in_bitpin", fee, budget, wd, delay, first_mid))
    for i, pair in enumerate(pairs):
        for r in runners:
            r.step(pair, (pairs, i + 1))
    for r in runners:
        r.finish()
    return runners


# ---------------------------------------------------------------------- reports ----
def parse_fee_scenarios(items):
    out = []
    for item in items:
        name, bp, nb = item.split(":")
        out.append({"name": name, "bp": Decimal(bp), "nb": Decimal(nb), "status": "SCENARIO_UNVERIFIED"})
    return out


def pct(x):
    return None if x is None else float(x * 100)


def summarize_runner(r, hours_covered, days):
    profits = [t["profit_toman"] for t in r.trades]
    total = sum(profits, Decimal(0))
    by_day = {}
    for t in r.trades:
        day = datetime.fromtimestamp(t["exec_t"], timezone.utc).strftime("%Y-%m-%d")
        by_day[day] = by_day.get(day, Decimal(0)) + t["profit_toman"]
    n = len(profits)
    per_day = (total / Decimal(hours_covered / 24)) if hours_covered and hours_covered >= 24 else None
    reasons = {}
    for d in r.directions:
        for k, v in r.rej[d].items():
            reasons[k] = reasons.get(k, 0) + v
    if hours_covered < VERDICT_MIN_HOURS:
        verdict = "NOT_ENOUGH_DATA_YET"
    elif n == 0:
        verdict = "NO_TRADABLE_OPPORTUNITIES"
    elif n < VERDICT_MIN_TRADES:
        verdict = "TOO_FEW_TRADES_TO_JUDGE"
    elif total <= 0 or statistics.median(profits) <= 0:
        verdict = "REFUTED_IN_SAMPLE"
    else:
        verdict = "POSITIVE_IN_SAMPLE_NOT_PROVEN"  # never "proven": 72 h is a pilot
    return {"mode": r.mode, "fee_scenario": r.fee["name"], "bitpin_fee": str(r.fee["bp"]), "nobitex_fee": str(r.fee["nb"]),
            "fee_status": r.fee["status"], "budget_toman": int(r.budget),
            "withdrawal_fee_usdt": str(r.wd) if r.mode == "all_in_bitpin" else None,
            "withdrawal_status": "SCENARIO_UNVERIFIED" if r.mode == "all_in_bitpin" else None,
            "positive_samples": dict(r.pos_samples), "episodes": len(r.episodes),
            "confirmed_episodes": sum(1 for e in r.episodes if e["confirmed"]), "trades": n,
            "total_net_toman": float(total), "mean_net_toman": float(total / n) if n else None,
            "median_net_toman": float(statistics.median(profits)) if n else None,
            "median_net_pct": pct(statistics.median([t["net_pct"] for t in r.trades])) if n else None,
            "win_rate": (sum(1 for p in profits if p > 0) / n) if n else None,
            "days_with_trades": len(by_day), "profitable_days": sum(1 for v in by_day.values() if v > 0),
            "net_per_day_toman": float(per_day) if per_day is not None else None,
            "extrapolated_30d_toman": float(per_day * 30) if per_day is not None else None,
            "meets_4m_monthly_target": (per_day * 30 >= TARGET_MONTHLY_TOMAN) if per_day is not None else None,
            "rejection_reasons": reasons, "verdict": verdict}


def gross_edge_stats(pairs):
    """Best-price (no depth, no fee) cross edge, per direction."""
    res = {}
    for d, (buy, sell) in DIRECTIONS.items():
        vals = [float(p[sell]["bids"][0][0] / p[buy]["asks"][0][0] - 1) * 100 for p in pairs if p["status"] == "OK"]
        if vals:
            vs = sorted(vals)
            res[d] = {"n": len(vs), "median_pct": statistics.median(vs), "p95_pct": vs[int(0.95 * (len(vs) - 1))],
                      "max_pct": vs[-1], "share_positive": sum(1 for v in vs if v > 0) / len(vs)}
        else:
            res[d] = None
    return res


def write_csv(path, rows, fields):
    with open(path, "w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=fields, extrasaction="ignore")
        w.writeheader()
        for row in rows:
            w.writerow(row)


# ------------------------------------------------------------ fetch diagnostics ----
def request_time(x):
    """Best available time of a request record (receive time, else request time); None if unknown."""
    return x.get("recv_epoch") or x.get("request_epoch")


def percentile(values, q):
    if not values:
        return None
    vs = sorted(values)
    return vs[int(q * (len(vs) - 1))]


def classify_error(x):
    """Bucket for a failed request: '403', '502', 'other_http' (any other non-2xx status),
    'parse_error' (a 2xx response whose body was unusable) or 'no_http_response' (timeout, DNS, TLS ...)."""
    http = x.get("http")
    if http == 403:
        return "403"
    if http == 502:
        return "502"
    if http is None:
        return "no_http_response"
    if 200 <= http < 300:
        return "parse_error"
    return "other_http"


def exchange_stats(records):
    """Success/error/response-time statistics for one exchange; no data -> None, never 0."""
    n = len(records)
    ok = [x for x in records if x.get("ok")]
    bad = [x for x in records if not x.get("ok")]
    def dur(x):
        d = x.get("duration")
        return d if isinstance(d, (int, float)) and not isinstance(d, bool) else None
    # successful responses only (kept under the original key names)
    durs = [dur(x) for x in ok if dur(x) is not None]
    # every request that received ANY HTTP response (200, 403, 502 ...): this is server/edge latency
    http_durs = [dur(x) for x in records if x.get("http") is not None and dur(x) is not None]
    # requests with no HTTP response at all: the duration is time-to-failure (usually the timeout), NOT latency
    fail_durs = [dur(x) for x in records if x.get("http") is None and dur(x) is not None]
    cls = {"403": 0, "502": 0, "other_http": 0, "parse_error": 0, "no_http_response": 0}
    for x in bad:
        cls[classify_error(x)] += 1
    return {"requests": n, "successes": len(ok), "errors": len(bad),
            "errors_403": cls["403"], "errors_502": cls["502"], "errors_other_http": cls["other_http"],
            "errors_parse": cls["parse_error"], "errors_no_http_response": cls["no_http_response"],
            "success_rate": (len(ok) / n) if n else None,
            "response_time_median_s": statistics.median(durs) if durs else None,
            "response_time_p95_s": percentile(durs, 0.95),
            "response_time_max_s": max(durs) if durs else None,
            "http_response_time_median_s": statistics.median(http_durs) if http_durs else None,
            "http_response_time_p95_s": percentile(http_durs, 0.95),
            "http_response_time_max_s": max(http_durs) if http_durs else None,
            "time_to_failure_no_http_median_s": statistics.median(fail_durs) if fail_durs else None,
            "time_to_failure_no_http_p95_s": percentile(fail_durs, 0.95),
            "time_to_failure_no_http_max_s": max(fail_durs) if fail_durs else None}


def error_samples(rows, limit=5):
    """First few DISTINCT failures per exchange with body/headers (for diagnosing the cause)."""
    out = {"bitpin": [], "nobitex": []}
    seen = set()
    for r in rows:
        for name in out:
            x = r[name]
            if x.get("ok") or len(out[name]) >= limit:
                continue
            key = (name, x.get("http"), x.get("error"), x.get("error_body"),
                   json.dumps(x.get("response_headers"), sort_keys=True))
            if key in seen:
                continue
            seen.add(key)
            out[name].append({"seq": r.get("seq"), "http": x.get("http"), "error": x.get("error"),
                              "error_body": x.get("error_body"), "response_headers": x.get("response_headers"),
                              "recv_utc": x.get("recv_utc"), "duration": x.get("duration")})
    return out


def hourly_report(rows, pairs, interval_seconds):
    """Per UTC hour and exchange: requests, successes, 403/502, response times; plus valid-pair coverage.
    Coverage % = valid pairs * interval / observed seconds of that hour; null when the hour has no observed window."""
    times = [t for r in rows for t in (request_time(r["bitpin"]), request_time(r["nobitex"])) if t]
    if not times:
        return []
    run_start, run_end = min(times), max(times)
    buckets = {}
    for r in rows:
        for name in ("bitpin", "nobitex"):
            t = request_time(r[name])
            if t is None:
                continue
            hour = int(t // 3600) * 3600
            buckets.setdefault(hour, {"bitpin": [], "nobitex": [], "pairs": 0, "valid": 0})[name].append(r[name])
    for p in pairs:
        if p.get("t") is None:
            continue
        hour = int(p["t"] // 3600) * 3600
        b = buckets.setdefault(hour, {"bitpin": [], "nobitex": [], "pairs": 0, "valid": 0})
        b["pairs"] += 1
        b["valid"] += 1 if p.get("status") == "OK" else 0
    out = []
    for hour in sorted(buckets):
        b = buckets[hour]
        window = min(hour + 3600, run_end) - max(hour, run_start)
        cov = min(100.0, b["valid"] * float(interval_seconds) / window * 100.0) if window > 0 else None
        out.append({"hour_utc": utc_iso(hour), "observed_window_seconds": window if window > 0 else None,
                    "bitpin": exchange_stats(b["bitpin"]), "nobitex": exchange_stats(b["nobitex"]),
                    "pairs": b["pairs"], "valid_pairs": b["valid"], "coverage_pct": cov})
    return out


def hourly_csv_rows(hourly):
    rows = []
    for h in hourly:
        row = {"hour_utc": h["hour_utc"], "pairs": h["pairs"], "valid_pairs": h["valid_pairs"],
               "coverage_pct": h["coverage_pct"]}
        for name in ("bitpin", "nobitex"):
            for k, v in h[name].items():
                row["%s_%s" % (name, k)] = v
        rows.append(row)
    return rows


def na(value, fmt):
    return "N/A" if value is None else fmt % value


def render_hourly_markdown(hourly):
    L = ["## Hourly report (UTC; N/A = no data)", "",
         "| hour | NB req | NB ok | NB 403 | NB 502 | NB ok % | NB ok med s | NB ok p95 s | NB any-HTTP med s | BP req | BP ok | BP ok % | BP med s | valid pairs | coverage % |",
         "|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|"]
    for h in hourly:
        nb, bp = h["nobitex"], h["bitpin"]
        L.append("| %s | %d | %d | %d | %d | %s | %s | %s | %s | %d | %d | %s | %s | %d/%d | %s |" % (
            h["hour_utc"][:13], nb["requests"], nb["successes"], nb["errors_403"], nb["errors_502"],
            na(nb["success_rate"] and nb["success_rate"] * 100, "%.1f") if nb["success_rate"] is not None else "N/A",
            na(nb["response_time_median_s"], "%.3f"), na(nb["response_time_p95_s"], "%.3f"),
            na(nb["http_response_time_median_s"], "%.3f"),
            bp["requests"], bp["successes"],
            ("%.1f" % (bp["success_rate"] * 100)) if bp["success_rate"] is not None else "N/A",
            na(bp["response_time_median_s"], "%.3f"), h["valid_pairs"], h["pairs"], na(h["coverage_pct"], "%.1f")))
    L.append("")
    return L


def render_fetch_markdown(fetch):
    L = ["## Fetch diagnostics", ""]
    for name in ("bitpin", "nobitex"):
        st = fetch.get("stats", {}).get(name)
        if not st:
            continue
        L.append("- %s: %d requests, %d ok (%s%%), 403: %d, 502: %d, other HTTP: %d, parse: %d, no HTTP response: %d" % (
            name, st["requests"], st["successes"], na(None if st["success_rate"] is None else st["success_rate"] * 100, "%.1f"),
            st["errors_403"], st["errors_502"], st["errors_other_http"], st["errors_parse"], st["errors_no_http_response"]))
        L.append("  - latency of successful responses: median %s s, p95 %s s | of ALL HTTP responses: median %s s, p95 %s s | "
                 "time-to-failure without HTTP response (not latency): median %s s, p95 %s s" % (
                     na(st["response_time_median_s"], "%.3f"), na(st["response_time_p95_s"], "%.3f"),
                     na(st["http_response_time_median_s"], "%.3f"), na(st["http_response_time_p95_s"], "%.3f"),
                     na(st["time_to_failure_no_http_median_s"], "%.3f"), na(st["time_to_failure_no_http_p95_s"], "%.3f")))
    for name, items in fetch.get("error_samples", {}).items():
        for it in items:
            L.append("  - sample %s seq %s: HTTP %s | headers %s | body %s" % (
                name, it["seq"], it["http"], json.dumps(it["response_headers"], ensure_ascii=False),
                json.dumps(it["error_body"], ensure_ascii=False)))
    L.append("")
    return L


HOURLY_FIELDS = (["hour_utc", "pairs", "valid_pairs", "coverage_pct"] +
                 ["%s_%s" % (n, k) for n in ("bitpin", "nobitex") for k in
                  ("requests", "successes", "errors", "errors_403", "errors_502", "errors_other_http",
                   "errors_parse", "errors_no_http_response", "success_rate", "response_time_median_s",
                   "response_time_p95_s", "response_time_max_s", "http_response_time_median_s",
                   "http_response_time_p95_s", "http_response_time_max_s", "time_to_failure_no_http_median_s",
                   "time_to_failure_no_http_p95_s", "time_to_failure_no_http_max_s")])


def resolve_interval(args):
    """Sampling interval used for coverage/hourly math: explicit --interval-hint, else the interval recorded
    by `collect` in <input>.meta.json, else the default.  Returns (seconds, source)."""
    hint = getattr(args, "interval_hint", None)
    if hint is not None:
        return float(hint), "argument --interval-hint"
    inputs = args.input if isinstance(args.input, (list, tuple)) else [args.input]
    values = []
    for path in inputs:
        try:
            v = json.loads(Path(str(path) + ".meta.json").read_text(encoding="utf-8")).get("interval_seconds")
        except (OSError, ValueError):
            continue
        if isinstance(v, (int, float)) and not isinstance(v, bool) and v > 0:
            values.append(float(v))
    if values:
        if len(set(values)) > 1:
            return max(values), "metadata (chunks disagree %s; largest used)" % sorted(set(values))
        return values[0], "metadata"
    return DEFAULT_INTERVAL_SECONDS, "default (no usable metadata)"


def analyze(args):
    rows = load_samples(args.input)
    interval_used, interval_source = resolve_interval(args)
    out = Path(args.out_dir)
    out.mkdir(parents=True, exist_ok=True)
    bitpin_div = Decimal(10) if args.bitpin_unit == "rial" else Decimal(1)
    nob_div, ratio = detect_nobitex_divisor(rows, bitpin_div)
    report = {"tool": "arbitrage_profit_study", "version": VERSION, "interval_seconds_used": interval_used, "interval_source": interval_source,
              "input": [str(x) for x in (args.input if isinstance(args.input, (list, tuple)) else [args.input])], "n_rows": len(rows),
              "unverified": UNVERIFIED_NOTES, "bitpin_unit_assumed": args.bitpin_unit + " (UNVERIFIED)",
              "nobitex_divisor_detected": str(nob_div) if nob_div else None,
              "nobitex_bitpin_median_mid_ratio_raw": float(ratio) if ratio is not None else None,
              "constants": {"budgets_toman": BUDGETS_TOMAN, "capital_toman": CAPITAL_TOMAN,
                            "max_pair_skew_s": MAX_PAIR_SKEW_SECONDS, "max_nobitex_age_s": MAX_NOBITEX_AGE_SECONDS,
                            "confirm_samples": CONFIRM_SAMPLES, "end_after_non_positive": END_AFTER_NON_POSITIVE,
                            "rearm_s": REARM_SECONDS, "verdict_min_hours": VERDICT_MIN_HOURS,
                            "verdict_min_trades": VERDICT_MIN_TRADES, "target_monthly_toman": TARGET_MONTHLY_TOMAN,
                            "transfer_delay_s": args.transfer_delay_seconds}}
    fetch = {"bitpin_ok": 0, "bitpin_fail": 0, "nobitex_ok": 0, "nobitex_fail": 0, "errors": {}}
    for r in rows:
        for name in ("bitpin", "nobitex"):
            x = r[name]
            fetch[name + ("_ok" if x.get("ok") else "_fail")] += 1
            if not x.get("ok"):
                key = "%s: %s" % (name, x.get("error"))
                fetch["errors"][key] = fetch["errors"].get(key, 0) + 1
    fetch["stats"] = {n: exchange_stats([r[n] for r in rows]) for n in ("bitpin", "nobitex")}
    fetch["error_samples"] = error_samples(rows)
    report["fetch"] = fetch
    report["runner_network"] = {}
    for pth in ([Path(str(x) + ".meta.json") for x in args.input] if isinstance(args.input, (list, tuple)) else []):
        try:
            meta = json.loads(pth.read_text(encoding="utf-8"))
            report["runner_network"][pth.name] = {"start": meta.get("runner_network_start"), "end": meta.get("runner_network_end"),
                                                  "recorded": meta.get("runner_network_recorded")}
        except (OSError, ValueError):
            report["runner_network"][pth.name] = {"start": None, "end": None, "recorded": None, "status": "UNAVAILABLE (no meta file)"}
    if nob_div is None:
        report["fatal"] = ("UNIT_MISMATCH_OR_NO_DATA: no valid pair or Nobitex/Bitpin ratio not near 1 or 10; "
                           "no profit is computed.")
        fatal_pairs = prepare_pairs(rows, bitpin_div, Decimal(1))
        for fp in fatal_pairs:  # units unknown here: nothing is valid
            if fp["status"] == "OK":
                fp["status"] = "UNIT_UNDETERMINED"
        report["hourly"] = hourly_report(rows, fatal_pairs, interval_used)
        report["pairs_without_time"] = sum(1 for p in fatal_pairs if p["t"] is None)
        (out / "report.json").write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
        (out / "report.md").write_text("# Net profit report\n\n**No profit computed.** " + report["fatal"] + "\n\n" +
                                       "\n".join(render_fetch_markdown(fetch) + render_hourly_markdown(report["hourly"])) + "\n",
                                       encoding="utf-8")
        write_csv(out / "hourly.csv", hourly_csv_rows(report["hourly"]), HOURLY_FIELDS)
        print(report["fatal"])
        return report
    pairs = prepare_pairs(rows, bitpin_div, nob_div)
    ok = [p for p in pairs if p["status"] == "OK"]
    coverage = calculate_coverage(pairs, interval_used)
    hours = coverage["valid_data_coverage_hours"]
    status_counts = {}
    for p in pairs:
        status_counts[p["status"]] = status_counts.get(p["status"], 0) + 1
    report["hourly"] = hourly_report(rows, pairs, interval_used)
    report["pairs_without_time"] = sum(1 for p in pairs if p["t"] is None)
    report.update({"hours_covered": hours, "coverage": coverage,
                   "pairs_total": len(pairs), "pairs_valid": len(ok),
                   "pair_status_counts": status_counts, "gross_best_price_edge": gross_edge_stats(pairs)})
    fees = parse_fee_scenarios(args.fee_scenario)
    runners = run_all(pairs, fees, [Decimal(x) for x in args.withdrawal_fee_usdt], args.transfer_delay_seconds)
    summaries = [summarize_runner(r, hours, hours / 24) for r in runners]
    report["scenarios"] = summaries
    # CSV outputs
    sample_rows = []
    for p in pairs:
        row = {"seq": p["seq"], "t_utc": utc_iso(p["t"]) if p["t"] else None, "status": p["status"],
               "skew_s": p["skew"], "nobitex_age_s": p["nobitex_age"]}
        if p["bp"] and p["nb"]:
            row["bitpin_bid"], row["bitpin_ask"] = float(p["bp"]["bids"][0][0]), float(p["bp"]["asks"][0][0])
            row["nobitex_bid"], row["nobitex_ask"] = float(p["nb"]["bids"][0][0]), float(p["nb"]["asks"][0][0])
            row["edge_buy_bitpin_sell_nobitex_pct"] = float(p["nb"]["bids"][0][0] / p["bp"]["asks"][0][0] - 1) * 100
            row["edge_buy_nobitex_sell_bitpin_pct"] = float(p["bp"]["bids"][0][0] / p["nb"]["asks"][0][0] - 1) * 100
            if p["status"] == "OK":
                for d, (buy, sell) in DIRECTIONS.items():
                    for b in BUDGETS_TOMAN:
                        e = evaluate(p[buy]["asks"], None, b, Decimal(0), Decimal(0), sell_bids=p[sell]["bids"])
                        row["%s_%d_status" % (d, b)] = e["status"]
                        if e["status"] == "OK":
                            row["%s_%d_gross_pct" % (d, b)] = float(e["net_pct"] * 100)
                            row["%s_%d_slip_buy_pct" % (d, b)] = float(e["slip_buy"] * 100)
                            row["%s_%d_slip_sell_pct" % (d, b)] = float(e["slip_sell"] * 100)
        sample_rows.append(row)
    fields = ["seq", "t_utc", "status", "skew_s", "nobitex_age_s", "bitpin_bid", "bitpin_ask", "nobitex_bid", "nobitex_ask",
              "edge_buy_bitpin_sell_nobitex_pct", "edge_buy_nobitex_sell_bitpin_pct"]
    for d in DIRECTIONS:
        for b in BUDGETS_TOMAN:
            fields += ["%s_%d_%s" % (d, b, s) for s in ("status", "gross_pct", "slip_buy_pct", "slip_sell_pct")]
    write_csv(out / "samples.csv", sample_rows, fields)
    ep_rows = []
    for r in runners:
        for e in r.episodes:
            ep_rows.append({**e, "start_utc": utc_iso(e["start_t"]), "end_utc": utc_iso(e["end_t"]),
                            "peak_net_pct": float(e["peak_net_pct"] * 100), "min_net_pct": float(e["min_net_pct"] * 100),
                            "depth_sufficient": True, "duration_resolution_s": interval_used})
    write_csv(out / "opportunities.csv", ep_rows, ["mode", "fee", "budget", "withdrawal_usdt", "direction", "start_utc", "end_utc",
              "duration_s", "duration_resolution_s", "n_positive", "peak_net_pct", "min_net_pct", "depth_sufficient",
              "confirmed", "traded", "outcome"])
    tr_rows = []
    for r in runners:
        for t in r.trades:
            tr_rows.append({**t, "entry_utc": utc_iso(t["entry_t"]), "exec_utc": utc_iso(t["exec_t"]),
                            "profit_toman": float(t["profit_toman"]), "net_pct": float(t["net_pct"] * 100),
                            "avg_buy": float(t["avg_buy"]), "avg_sell": float(t["avg_sell"]),
                            "slip_buy": float(t["slip_buy"] * 100), "slip_sell": float(t["slip_sell"] * 100)})
    write_csv(out / "trades.csv", tr_rows, ["mode", "fee", "budget", "withdrawal_usdt", "direction", "entry_utc", "exec_utc",
              "profit_toman", "net_pct", "avg_buy", "avg_sell", "slip_buy", "slip_sell"])
    write_csv(out / "hourly.csv", hourly_csv_rows(report["hourly"]), HOURLY_FIELDS)
    report["files"] = ["samples.csv", "opportunities.csv", "trades.csv", "hourly.csv", "report.json", "report.md"]
    (out / "report.json").write_text(json.dumps(report, indent=2, ensure_ascii=False, default=str), encoding="utf-8")
    (out / "report.md").write_text(render_markdown(report), encoding="utf-8")
    print("analysis written to", out)
    return report


def render_markdown(rep):
    cov = rep["coverage"]
    L = ["# Net profit report (read-only study)", "",
         "Valid data coverage: %.2f h | wall-clock span: %.2f h | coverage: %.1f%%" %
         (cov["valid_data_coverage_hours"], cov["wall_clock_span_hours"], cov["coverage_pct"]),
         "Uncovered gaps: %d | gap time: %.1f s | longest uncovered interval: %.1f s | invalid intervals: %d" %
         (cov["gap_count"], cov["gap_seconds"], cov["longest_uncovered_interval_seconds"], cov["invalid_intervals"]),
         "Valid pairs: %d / %d | pairs without any timestamp: %s | sampling interval used: %s s (%s)" % (
             rep["pairs_valid"], rep["pairs_total"], rep.get("pairs_without_time", "N/A"),
             rep.get("interval_seconds_used", "N/A"), rep.get("interval_source", "N/A")),
         "Pair status counts: %s" % json.dumps(rep["pair_status_counts"]),
         "Fetch: %s" % json.dumps({k: v for k, v in rep["fetch"].items() if k not in ("stats", "error_samples")}, ensure_ascii=False),
         "Runner network: %s" % json.dumps(rep.get("runner_network"), ensure_ascii=False), ""]
    L += render_fetch_markdown(rep["fetch"]) + render_hourly_markdown(rep.get("hourly", []))
    L += ["## Limitations (UNVERIFIED / not modelled)", ""]
    L += ["- " + x for x in rep["unverified"]]
    L += ["", "## Best-price gross edge (no depth, no fee), % ", "", "```", json.dumps(rep["gross_best_price_edge"], indent=1), "```", "",
          "## Scenarios (all fees are scenarios, NOT verified)", "",
          "| mode | fee | budget | wd USDT | trades | total net toman | median net % | win | 30d est. | verdict |",
          "|---|---|---|---|---|---|---|---|---|---|"]
    for s in rep["scenarios"]:
        f = lambda v, fmt: "-" if v is None else fmt % v
        L.append("| %s | %s | %d | %s | %d | %s | %s | %s | %s | %s |" % (
            s["mode"], s["fee_scenario"], s["budget_toman"], s["withdrawal_fee_usdt"] or "-", s["trades"],
            f(s["total_net_toman"], "%.0f"), f(s["median_net_pct"], "%.3f"), f(s["win_rate"], "%.2f"),
            f(s["extrapolated_30d_toman"], "%.0f"), s["verdict"]))
    L += ["", "A positive row is NOT proof: fees are assumptions, and REST polling is an optimistic upper bound.", ""]
    return "\n".join(L)


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    c = sub.add_parser("collect")
    c.add_argument("--out", default="arb_samples.jsonl")
    c.add_argument("--duration-seconds", type=float, required=True)
    c.add_argument("--interval", type=float, default=DEFAULT_INTERVAL_SECONDS)
    c.add_argument("--record-runner-network", choices=["auto", "yes", "no"], default="auto",
                   help="record the public egress IP/region (auto = only on GitHub Actions)")
    a = sub.add_parser("analyze")
    a.add_argument("--input", required=True, nargs="+", help="one or more JSONL chunk files")
    a.add_argument("--out-dir", default="arb_report")
    a.add_argument("--fee-scenario", action="append", help="name:bitpin_fee:nobitex_fee as fractions (UNVERIFIED)")
    a.add_argument("--withdrawal-fee-usdt", action="append", help="USDT withdrawal fee scenario (UNVERIFIED)")
    a.add_argument("--transfer-delay-seconds", type=float, default=DEFAULT_TRANSFER_DELAY)
    a.add_argument("--bitpin-unit", choices=["toman", "rial"], default="toman")
    a.add_argument("--interval-hint", type=float, default=None,
                   help="override the sampling interval; default: read from <input>.meta.json")
    args = ap.parse_args(argv)
    if args.cmd == "collect":
        collect(args)
    else:
        args.fee_scenario = args.fee_scenario or DEFAULT_FEE_SCENARIOS
        args.withdrawal_fee_usdt = args.withdrawal_fee_usdt or DEFAULT_WITHDRAWAL_USDT
        analyze(args)


if __name__ == "__main__":
    main()
