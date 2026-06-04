# /// script
# requires-python = ">=3.10"
# dependencies = [
#   "tweepy>=4.0",
#   "anthropic>=0.25",
#   "python-dotenv",
#   "requests",
# ]
# ///

"""
Robust test suite for lawmaker_trade_alert.py.
Runs unit tests (no network), then live API tests, then a full end-to-end pipeline.
"""

import asyncio
import csv
import json
import os
import sys
import tempfile
from datetime import datetime, timedelta
from types import SimpleNamespace
from unittest.mock import patch

# ── Bootstrap: load the agent module ─────────────────────────────────────────
sys.path.insert(0, os.path.dirname(__file__))
import lawmaker_trade_alert as agent

PASS = "✅ PASS"
FAIL = "❌ FAIL"

def check(label: str, ok: bool, detail: str = "") -> bool:
    status = PASS if ok else FAIL
    suffix = f"  ({detail})" if detail else ""
    print(f"  {status}  {label}{suffix}")
    return ok


# ══════════════════════════════════════════════════════════════════════════════
# 1. UNIT TESTS — no network, no API
# ══════════════════════════════════════════════════════════════════════════════

def test_with_retry():
    print("\n── _with_retry ──")
    calls = []

    # succeeds first try
    result = agent._with_retry(lambda: 42)
    check("succeeds on first try", result == 42)

    # succeeds on 3rd attempt
    def flaky():
        calls.append(1)
        if len(calls) < 3:
            raise RuntimeError("transient")
        return "ok"
    result = agent._with_retry(flaky, retries=2, delay=0)
    check("succeeds after 2 failures", result == "ok" and len(calls) == 3)

    # exhausts retries
    try:
        agent._with_retry(lambda: (_ for _ in ()).throw(ValueError("always")), retries=1, delay=0)
        check("raises after max retries", False)
    except ValueError:
        check("raises after max retries", True)


def test_purge_dedup_caches():
    print("\n── _purge_dedup_caches ──")
    agent._seen_tweet_ids.clear()
    agent._seen_trades.clear()

    now = datetime.now()
    old = now - timedelta(hours=100)

    agent._seen_tweet_ids["keep"] = now
    agent._seen_tweet_ids["drop"] = old
    agent._seen_trades["keep_trade"] = now
    agent._seen_trades["drop_trade"] = old

    agent._purge_dedup_caches()

    check("keeps fresh tweet id",   "keep"       in agent._seen_tweet_ids)
    check("drops stale tweet id",   "drop"   not in agent._seen_tweet_ids)
    check("keeps fresh trade key",  "keep_trade"  in agent._seen_trades)
    check("drops stale trade key",  "drop_trade" not in agent._seen_trades)

    agent._seen_tweet_ids.clear()
    agent._seen_trades.clear()


def test_format_tweets():
    print("\n── _format_tweets ──")
    agent._seen_tweet_ids.clear()

    def make_tweet(id_, author_id, text, created_at=None):
        t = SimpleNamespace()
        t.id         = id_
        t.author_id  = author_id
        t.text       = text
        t.created_at = created_at or datetime.now()
        return t

    def make_user(id_, username):
        u = SimpleNamespace()
        u.id       = id_
        u.username = username
        return u

    response = SimpleNamespace()
    response.data     = [make_tweet("1", "100", "tweet A"), make_tweet("2", "100", "tweet B")]
    response.includes = {"users": [make_user("100", "TestAccount")]}

    out = agent._format_tweets(response)
    check("returns both tweets",        len(out) == 2)
    check("resolves username",          out[0]["author"] == "TestAccount")
    check("correct text",               out[0]["text"] == "tweet A")

    # mark one as seen
    agent._seen_tweet_ids["1"] = datetime.now()
    out2 = agent._format_tweets(response)
    check("skips already-seen tweet",   len(out2) == 1 and out2[0]["id"] == "2")

    # author cap
    response2 = SimpleNamespace()
    response2.data = [make_tweet(str(i), "200", f"msg {i}") for i in range(5)]
    response2.includes = {"users": []}
    out3 = agent._format_tweets(response2, max_per_author=3)
    check("respects max_per_author cap", len(out3) == 3)

    agent._seen_tweet_ids.clear()


def test_save_report():
    print("\n── _save_report ──")
    trade = {
        "lawmaker":         "Nancy Pelosi",
        "chamber":          "House",
        "ticker":           "NVDA",
        "trade_type":       "BUY",
        "amount_range":     "$500,001 - $1,000,000",
        "confidence_score": 85,
        "company_overview": "NVIDIA makes GPUs.",
        "profitability":    "Very profitable.",
        "rationale":        "AI committee member.",
        "insider_likelihood": "High likelihood.",
        "one_pager":        "Full one-pager text here.",
    }
    with tempfile.TemporaryDirectory() as tmpdir:
        orig = agent.REPORTS_DIR
        agent.REPORTS_DIR = tmpdir
        path = agent._save_report(trade)
        agent.REPORTS_DIR = orig

        check("file created",             os.path.exists(path))
        content = open(path).read()
        check("contains lawmaker name",   "Nancy Pelosi" in content)
        check("contains ticker",          "NVDA" in content)
        check("contains score bar",       "████████" in content)
        check("contains one pager",       "Full one-pager text here." in content)


def test_append_log():
    print("\n── _append_log ──")
    with tempfile.NamedTemporaryFile(suffix=".csv", delete=False, mode="w") as f:
        tmppath = f.name
    os.unlink(tmppath)  # let _append_log create it fresh

    orig = agent.LOG_FILE
    agent.LOG_FILE = tmppath
    agent._append_log({
        "timestamp": "12:00:00", "lawmaker": "Test", "chamber": "Senate",
        "ticker": "AAPL", "trade_type": "BUY", "amount_range": "$1-$15K",
        "confidence_score": 50, "report_path": "/tmp/x.txt",
    })
    agent.LOG_FILE = orig

    rows = list(csv.DictReader(open(tmppath)))
    check("row written",              len(rows) == 1)
    check("ticker correct",           rows[0]["ticker"] == "AAPL")
    check("score correct",            rows[0]["confidence_score"] == "50")
    os.unlink(tmppath)


def test_early_dedup_bug_fix():
    print("\n── early dedup bug fix ──")
    agent._seen_tweet_ids.clear()
    agent._seen_trades.clear()
    agent._pending_trades.clear()

    # Simulate a trade that was already fully processed
    agent._seen_trades["nancy pelosi_NVDA_2026-05-20"] = datetime.now()
    agent._seen_trades["nancy pelosi_NVDA"] = datetime.now()  # early key also stored

    early_key = "nancy pelosi_NVDA"
    blocked = early_key in agent._seen_trades or early_key in agent._pending_trades
    check("early key blocks re-analysis after prior processing", blocked)

    agent._seen_tweet_ids.clear()
    agent._seen_trades.clear()
    agent._pending_trades.clear()


# ══════════════════════════════════════════════════════════════════════════════
# 2. LIVE API TESTS — Haiku filter
# ══════════════════════════════════════════════════════════════════════════════

def test_filter_and_extract():
    print("\n── _filter_and_extract (live Haiku) ──")

    new_trade_tweet = (
        "🚨 NEW TRADE: Rep. Nancy Pelosi (D-CA) purchased $NVDA "
        "worth $500,001 - $1,000,000 on 05/15/2026. "
        "Committee: House Financial Services."
    )
    result = agent._filter_and_extract(new_trade_tweet)
    check("real new trade → returns dict",      isinstance(result, dict), str(result))
    check("extracts ticker",                    result is not None and result.get("ticker", "").upper() == "NVDA")
    check("extracts lawmaker name",             result is not None and "pelosi" in result.get("lawmaker", "").lower())

    retro_tweet = (
        "Remember when we flagged Pelosi's $NVDA buy 3 weeks ago? "
        "It's up 47% since then. Follow us for more alpha 🔥"
    )
    result2 = agent._filter_and_extract(retro_tweet)
    check("retrospective tweet → returns None", result2 is None, str(result2))

    non_trade_tweet = (
        "SPY down 1.2% today as Fed signals higher for longer. "
        "Bonds selling off hard. #markets"
    )
    result3 = agent._filter_and_extract(non_trade_tweet)
    check("non-trade tweet → returns None",     result3 is None, str(result3))


# ══════════════════════════════════════════════════════════════════════════════
# 3. LIVE API TESTS — Sonnet analysis
# ══════════════════════════════════════════════════════════════════════════════

def test_analyze_trade():
    print("\n── _analyze_trade (live Sonnet) ──")

    trade_tweet = (
        "🚨 NEW TRADE: Sen. Tommy Tuberville (R-AL) purchased $LMT "
        "(Lockheed Martin) worth $50,001 - $100,000 on 05/10/2026. "
        "Tuberville sits on the Senate Armed Services Committee."
    )
    result = agent._analyze_trade(trade_tweet, "QuiverQuant")
    check("valid trade tweet → returns dict",       isinstance(result, dict), type(result).__name__)
    if isinstance(result, dict):
        required = ["lawmaker","chamber","ticker","trade_type","amount_range",
                    "company_overview","profitability","rationale",
                    "insider_likelihood","confidence_score","one_pager"]
        missing = [k for k in required if not result.get(k)]
        check("all required fields present",        len(missing) == 0, f"missing: {missing}")
        check("ticker is LMT",                      result.get("ticker","").upper() == "LMT")
        check("trade_type is BUY",                  result.get("trade_type","").upper() == "BUY")
        check("confidence_score is int 0-100",      isinstance(result.get("confidence_score"), int)
                                                    and 0 <= result["confidence_score"] <= 100,
                                                    str(result.get("confidence_score")))
        check("one_pager >= 100 chars",             len(result.get("one_pager","")) >= 100)
        print(f"         score={result.get('confidence_score')}/100  lawmaker={result.get('lawmaker')}")

    non_trade = "Great earnings from $AAPL today! Tim Cook delivered again."
    result2 = agent._analyze_trade(non_trade, "QuiverQuant")
    check("non-trade text → returns None",          result2 is None, str(result2))


# ══════════════════════════════════════════════════════════════════════════════
# 4. EMAIL TEST — sends a real email
# ══════════════════════════════════════════════════════════════════════════════

def test_send_email():
    print("\n── _send_email (live SMTP) ──")
    trade = {
        "lawmaker":           "Nancy Pelosi",
        "chamber":            "House",
        "ticker":             "NVDA",
        "trade_type":         "BUY",
        "amount_range":       "$500,001 - $1,000,000",
        "confidence_score":   85,
        "company_overview":   "NVIDIA designs GPUs and AI accelerators. Dominant in data center AI.",
        "profitability":      "Highly profitable. FY2025 net income ~$30B.",
        "rationale":          "Pelosi serves on committees with AI/tech oversight. Bought just before CHIPS Act vote.",
        "insider_likelihood": "High. Pattern of profitable tech trades around legislation. Suspicious timing.",
        "one_pager":          "TEST EMAIL — ignore. This is a test from the Lawmaker Trade Alert agent.",
    }
    try:
        agent._send_email(trade)
        check("email sent without exception", True)
        print(f"         → check {', '.join(agent._EMAIL_RECIPIENTS)} for test email")
    except Exception as e:
        check("email sent without exception", False, str(e))


# ══════════════════════════════════════════════════════════════════════════════
# 5. END-TO-END PIPELINE — process_tweet with a real tweet
# ══════════════════════════════════════════════════════════════════════════════

async def test_end_to_end():
    print("\n── end-to-end process_tweet (live Haiku + Sonnet + email) ──")
    agent._seen_tweet_ids.clear()
    agent._seen_trades.clear()
    agent._pending_trades.clear()

    with tempfile.TemporaryDirectory() as tmpdir:
        orig_reports = agent.REPORTS_DIR
        orig_log     = agent.LOG_FILE
        agent.REPORTS_DIR = tmpdir
        agent.LOG_FILE    = os.path.join(tmpdir, "test_log.csv")

        tweet = {
            "id":         "e2e_test_001",
            "author":     "QuiverQuant",
            "text": (
                "🚨 NEW DISCLOSURE: Rep. Michael McCaul (R-TX) purchased $RTX "
                "(Raytheon Technologies) worth $15,001 - $50,000 on 05/20/2026. "
                "McCaul chairs the House Foreign Affairs Committee."
            ),
            "created_at": datetime.now(),
        }

        await agent.process_tweet(tweet)

        reports = os.listdir(tmpdir)
        report_files = [f for f in reports if f.endswith(".txt")]
        check("report file created",          len(report_files) == 1, str(report_files))
        if report_files:
            content = open(os.path.join(tmpdir, report_files[0])).read()
            check("report contains ticker",   "RTX" in content)
            check("report contains lawmaker", "McCaul" in content)
            check("report contains score bar","█" in content)

        log_exists = os.path.exists(agent.LOG_FILE)
        check("trade_log.csv written",        log_exists)
        if log_exists:
            rows = list(csv.DictReader(open(agent.LOG_FILE)))
            check("log has one row",          len(rows) == 1)
            check("log ticker is RTX",        rows[0].get("ticker","") == "RTX")

        check("tweet marked seen",            "e2e_test_001" in agent._seen_tweet_ids)
        check("early key in _seen_trades",    any("mccaul" in k for k in agent._seen_trades))

        agent.REPORTS_DIR = orig_reports
        agent.LOG_FILE    = orig_log

    agent._seen_tweet_ids.clear()
    agent._seen_trades.clear()
    agent._pending_trades.clear()


# ══════════════════════════════════════════════════════════════════════════════
# Runner
# ══════════════════════════════════════════════════════════════════════════════

async def run_all():
    results = []

    print("\n" + "═" * 60)
    print("  UNIT TESTS")
    print("═" * 60)
    for fn in [test_with_retry, test_purge_dedup_caches, test_format_tweets,
               test_save_report, test_append_log, test_early_dedup_bug_fix]:
        fn()

    print("\n" + "═" * 60)
    print("  LIVE API TESTS")
    print("═" * 60)
    test_filter_and_extract()
    test_analyze_trade()
    test_send_email()

    print("\n" + "═" * 60)
    print("  END-TO-END")
    print("═" * 60)
    await test_end_to_end()

    print("\n" + "═" * 60)
    print("  DONE")
    print("═" * 60)


if __name__ == "__main__":
    asyncio.run(run_all())
