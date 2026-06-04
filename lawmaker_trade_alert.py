# /// script
# requires-python = ">=3.10"
# dependencies = [
#   "tweepy>=4.0",
#   "anthropic>=0.25",
#   "python-dotenv",
#   "requests",
#   "ddgs>=1.0",
#   "mysql-connector-python",
#   "massive>=2.4.0",
#   "pandas",
#   "numpy",
#   "yfinance",
#   "beautifulsoup4",
#   "pdfplumber",
# ]
# ///

import asyncio
import csv
import json
import os
import re
import smtplib
import sys
import time
from datetime import date, datetime, timedelta, timezone
from email.mime.application import MIMEApplication
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText

from dotenv import load_dotenv

_here = os.path.dirname(__file__)
load_dotenv(os.path.join(_here, ".env"))
sys.path.insert(0, os.path.join(_here, ".."))
from polygon_utils import get_data_from_polygon

import anthropic
import requests
import tweepy

# ── Configuration ──────────────────────────────────────────────────────────────
POLL_INTERVAL       = 300
LOOKBACK_MINUTES    = 6
TWITTER_MAX_RESULTS = 100

NTFY_TOPIC = os.environ.get("NTFY_TOPIC", "")

_SMTP_HOST        = "mail.smarshmail.com"
_SMTP_PORT        = 587
_EMAIL_SENDER     = "YOUR_SMTP_EMAIL"
_EMAIL_PASS       = "YOUR_SMTP_PASSWORD"
_EMAIL_RECIPIENTS            = ["YOUR_ICE_EMAIL_1", "YOUR_DB_USER@im.ice"]
_EMAIL_RECIPIENTS_ATTACHMENT = ["YOUR_SMTP_EMAIL", "YOUR_DB_USER@marathontradingllc.com"]

_DB_CONFIG = {
    "host":     "YOUR_DB_HOST",
    "port":     3306,
    "database": "marathon",
    "user":     "YOUR_DB_USER",
    "password": "YOUR_DB_PASSWORD",
}

LAWMAKER_TRADE_ACCOUNTS = [
    "QuiverQuant",
    "GovStockTracker",
    "capitol2iq",
    "BeatTheInsider",
]

LOG_FILE         = os.path.join(_here, "trade_log.csv")
REPORTS_DIR      = os.path.join(_here, "reports")
_LAST_POLL_FILE  = os.path.join(_here, ".last_poll")
_USER_MAP_FILE   = os.path.join(_here, ".user_map.json")  # cached author_id → username
_MAX_LOOKBACK_DAYS = 6   # stay safely inside Twitter's rolling 7-day recent search window

_TRADE_DEDUP_HOURS  = 24
_TWEET_EXPIRY_HOURS = 48

# ── Clients ────────────────────────────────────────────────────────────────────
_anthropic = anthropic.Anthropic(api_key=os.environ["ANTHROPIC_API_KEY"])
_twitter: tweepy.Client | None = None

# ── Dedup state ────────────────────────────────────────────────────────────────
_seen_tweet_ids: dict[str, datetime] = {}
_seen_trades:    dict[str, datetime] = {}
_pending_trades: set[str]            = set()


def _purge_dedup_caches() -> None:
    now          = datetime.now()
    tweet_cutoff = now - timedelta(hours=_TWEET_EXPIRY_HOURS)
    trade_cutoff = now - timedelta(hours=_TRADE_DEDUP_HOURS)
    for tid in [k for k, v in _seen_tweet_ids.items() if v < tweet_cutoff]:
        del _seen_tweet_ids[tid]
    for key in [k for k, v in _seen_trades.items() if v < trade_cutoff]:
        del _seen_trades[key]


# ── Ticker sanitiser ──────────────────────────────────────────────────────────
def _clean_ticker(raw) -> str:
    """Safely extract a single valid ticker from any value Sonnet or Haiku returns.
    Handles None, empty string, or comma-separated multiples ('GD, GE, PH' → 'GD')."""
    if not raw:
        return ""
    first = str(raw).split(",")[0].strip()
    return re.sub(r"[^A-Z0-9]", "", first.upper())


# ── Retry helper ───────────────────────────────────────────────────────────────
def _with_retry(fn, retries: int = 2, delay: float = 3.0):
    last_exc = None
    for attempt in range(retries + 1):
        try:
            return fn()
        except Exception as e:
            last_exc = e
            if attempt < retries:
                time.sleep(delay)
    raise last_exc


# ── Amount parsing ─────────────────────────────────────────────────────────────
def _parse_amount_range(amount_str: str | None) -> tuple[int | None, int | None]:
    """Parse '$15,001 - $50,000' → (15001, 50000). Returns (None, None) if unparseable."""
    if not amount_str:
        return None, None
    nums = [int(n.replace(",", "")) for n in re.findall(r"[\d,]+", amount_str)
            if n.replace(",", "").isdigit()]
    if len(nums) >= 2:
        return nums[0], nums[1]
    if len(nums) == 1:
        return nums[0], nums[0]
    return None, None


# ── Last-poll persistence ──────────────────────────────────────────────────────
def _load_last_poll() -> datetime:
    """Return the timestamp of the last successful poll, or 7 days ago if no record."""
    try:
        ts = open(_LAST_POLL_FILE).read().strip()
        last = datetime.fromisoformat(ts)
        floor = datetime.now(timezone.utc) - timedelta(days=_MAX_LOOKBACK_DAYS)
        return max(last, floor)
    except Exception:
        return datetime.now(timezone.utc) - timedelta(days=_MAX_LOOKBACK_DAYS)


def _save_last_poll() -> None:
    with open(_LAST_POLL_FILE, "w") as f:
        f.write(datetime.now(timezone.utc).isoformat())


# ── User map (author_id → username) — fetched once, saved to disk forever ─────
_user_map: dict[str, str] = {}

def _load_user_map() -> dict[str, str]:
    try:
        return json.load(open(_USER_MAP_FILE))
    except Exception:
        return {}

def _save_user_map(m: dict[str, str]) -> None:
    with open(_USER_MAP_FILE, "w") as f:
        json.dump(m, f)

def _fetch_and_cache_user_map(client: tweepy.Client) -> dict[str, str]:
    """Look up author IDs for all monitored accounts once, save to disk."""
    m = {}
    for username in LAWMAKER_TRADE_ACCOUNTS:
        try:
            resp = client.get_user(username=username)
            if resp.data:
                m[str(resp.data.id)] = resp.data.username
        except Exception as e:
            print(f"[WARN] Could not resolve @{username}: {e}")
    _save_user_map(m)
    print(f"[USER MAP] Cached {len(m)} accounts → {_USER_MAP_FILE}")
    return m


# ── Tweet formatting ───────────────────────────────────────────────────────────
def _format_tweets(response, max_per_author: int = 20) -> list[dict]:
    if not response or not response.data:
        return []
    out = []
    author_counts: dict[str, int] = {}
    for tweet in response.data:
        if str(tweet.id) in _seen_tweet_ids:
            continue
        author_id = str(tweet.author_id)
        if author_counts.get(author_id, 0) >= max_per_author:
            continue
        author_counts[author_id] = author_counts.get(author_id, 0) + 1
        out.append({
            "id":         str(tweet.id),
            "author":     _user_map.get(author_id, author_id),
            "text":       tweet.text,
            "created_at": tweet.created_at,
        })
    return out


# ── Haiku filter ───────────────────────────────────────────────────────────────
def _filter_and_extract(tweet_text: str) -> dict | None:
    """Returns {lawmaker, tickers: [...], trade_date} for a newly disclosed trade, else None.
    tickers is always a list — handles tweets disclosing multiple stocks at once."""
    msg = _with_retry(lambda: _anthropic.messages.create(
        model="claude-haiku-4-5-20251001",
        max_tokens=150,
        messages=[{
            "role": "user",
            "content": (
                "Does this tweet report a NEWLY DISCLOSED trade by a U.S. senator or congressperson? "
                "Reply NO if it is a retrospective, follow-up, performance recap, or look-back. "
                "If YES, reply with JSON only — tickers must be a list even if only one stock: "
                '{"lawmaker": "<full name>", "chamber": "House or Senate", "tickers": ["<TICKER1>", "<TICKER2>", ...], "trade_date": "<YYYY-MM-DD or null>"}. '
                "If NO, reply with the single word NO.\n\n"
                f"Tweet: {tweet_text}"
            ),
        }],
    ))
    text = msg.content[0].text.strip()
    if text.upper().startswith("NO"):
        return None
    text = re.sub(r"^```(?:json)?\n?", "", text)
    text = re.sub(r"\n?```$", "", text)
    try:
        parsed = json.loads(text)
        # Normalise: handle both "ticker" (old) and "tickers" (new) keys
        if "ticker" in parsed and "tickers" not in parsed:
            parsed["tickers"] = [parsed.pop("ticker")]
        if not isinstance(parsed.get("tickers"), list):
            parsed["tickers"] = [parsed.get("tickers")]
        return parsed
    except json.JSONDecodeError:
        return None


def _scrape_trade_date(tweet_text: str, tweet_date: date) -> int | None:
    """Follow any t.co link in the tweet and try to scrape the actual trade date.
    Returns days_lag if found and valid (0-90), else None."""
    urls = re.findall(r"https://t\.co/\S+", tweet_text)
    if not urls:
        return None
    try:
        r = requests.get(urls[0], timeout=8, allow_redirects=True)
        # Look for a date pattern in the page text (YYYY-MM-DD or Month DD, YYYY)
        text = r.text
        # Try ISO format first
        iso = re.search(r"20\d{2}-\d{2}-\d{2}", text)
        if iso:
            trade_dt = date.fromisoformat(iso.group())
            lag = (tweet_date - trade_dt).days
            if 0 <= lag <= 365:  # sanity check — return raw lag, filter applied by caller
                return lag
    except Exception:
        pass
    return None


# ── Congressional filing scraper ──────────────────────────────────────────────
def _search_house_ptrs(lawmaker_name: str) -> list[dict]:
    """Search House Clerk for PTR filings sorted most-recent-first."""
    from bs4 import BeautifulSoup
    last_name = lawmaker_name.strip().split()[-1]
    try:
        r = requests.post(
            "https://disclosures-clerk.house.gov/FinancialDisclosure/ViewMemberSearchResult",
            data={"searchparam": last_name, "searchtype": "1"},
            headers={"User-Agent": "Mozilla/5.0"},
            timeout=10,
        )
        r.raise_for_status()
        soup = BeautifulSoup(r.text, "html.parser")
        results = []
        for row in soup.select("table tr")[1:]:
            cols = row.find_all("td")
            if len(cols) < 4:
                continue
            member      = cols[0].get_text(strip=True)
            year        = cols[2].get_text(strip=True)
            filing_type = cols[3].get_text(strip=True)
            link        = row.find("a", href=True)
            if lawmaker_name.split()[-1].lower() not in member.lower():
                continue
            if "PTR" not in filing_type.upper():
                continue
            pdf_href = link["href"] if link else None
            results.append({
                "year":    year,
                "pdf_url": f"https://disclosures-clerk.house.gov/{pdf_href}" if pdf_href else None,
            })
        results.sort(key=lambda x: x.get("year", "0"), reverse=True)
        return results[:8]
    except Exception as e:
        print(f"[WARN] House PTR search failed for {lawmaker_name}: {e}")
        return []


def _scrape_ptr_pdf_for_date(pdf_url: str, ticker: str) -> str | None:
    """Download a House PTR PDF and return the first transaction date found for the ticker."""
    import io, pdfplumber
    if not pdf_url:
        return None
    try:
        r = requests.get(pdf_url, headers={"User-Agent": "Mozilla/5.0"}, timeout=12)
        if r.status_code != 200 or "pdf" not in r.headers.get("content-type", "").lower():
            return None
        with pdfplumber.open(io.BytesIO(r.content)) as pdf:
            for page in pdf.pages:
                text = page.extract_text() or ""
                if ticker.upper() not in text.upper():
                    continue
                for line in text.split("\n"):
                    if ticker.upper() in line.upper():
                        dates = re.findall(r"\d{1,2}/\d{1,2}/\d{4}", line)
                        if dates:
                            try:
                                return datetime.strptime(dates[0], "%m/%d/%Y").date().isoformat()
                            except ValueError:
                                pass
    except Exception:
        pass
    return None


def _get_trade_date_from_filing(lawmaker_name: str, chamber: str, ticker: str) -> str | None:
    """Scrape actual transaction date from congressional filing. House only for now."""
    if chamber != "House":
        return None
    ptrs = _search_house_ptrs(lawmaker_name)
    for ptr in ptrs:
        result = _scrape_ptr_pdf_for_date(ptr.get("pdf_url", ""), ticker)
        if result:
            return result
    return None


def _get_price_on_date(ticker: str, target: date) -> float | None:
    """Return closing price on or just after target date using Polygon daily bars."""
    try:
        bars = get_data_from_polygon(
            ticker,
            from_date_=datetime.combine(target, datetime.min.time()),
            multiplier=1,
            timespan="day",
        )
        if bars is not None and not bars.empty:
            return float(bars["close"].iloc[0])
    except Exception:
        pass
    return None


# ── Committee lookup ───────────────────────────────────────────────────────────
def _lookup_committees(lawmaker_name: str) -> str:
    try:
        from ddgs import DDGS
        query = f"{lawmaker_name} congressman senator committee assignments 119th congress 2025 2026"
        with DDGS() as ddgs:
            results = list(ddgs.text(query, max_results=4))
        return "\n".join(
            f"- {r.get('title','')}: {r.get('body','')[:300]}" for r in results
        ) if results else ""
    except Exception as e:
        print(f"[WARN] Committee lookup failed for {lawmaker_name}: {e}")
        return ""


# ── Pending legislation lookup ─────────────────────────────────────────────────
def _lookup_pending_legislation(ticker: str, company_name: str) -> str:
    try:
        from ddgs import DDGS
        query = f"{company_name or ticker} legislation bill congress senate house 2025 2026 pending"
        with DDGS() as ddgs:
            results = list(ddgs.text(query, max_results=3))
        return "\n".join(
            f"- {r.get('title','')}: {r.get('body','')[:250]}" for r in results
        ) if results else ""
    except Exception as e:
        print(f"[WARN] Legislation lookup failed for {ticker}: {e}")
        return ""


# ── DB helpers ─────────────────────────────────────────────────────────────────
def _get_db_connection():
    import mysql.connector
    return mysql.connector.connect(**_DB_CONFIG)


def _get_current_price(ticker: str) -> float | None:
    try:
        bars = get_data_from_polygon(ticker, from_date_=datetime.now() - timedelta(days=5))
        if bars is not None and not bars.empty:
            return float(bars["close"].iloc[-1])
    except Exception as e:
        print(f"[WARN] Price fetch failed for {ticker}: {e}")
    return None


def _get_prior_trades_context(ticker: str, current_lawmaker: str) -> str:
    """Query DB for recent congressional trades in this ticker, with return-since-disclosure."""
    try:
        cnx = _get_db_connection()
        cursor = cnx.cursor(dictionary=True)
        cursor.execute("""
            SELECT lawmaker, chamber, trade_type, trade_date, disclosure_date,
                   price_at_disclosure, amount_range, days_disclosure_lag
            FROM test_yash.lawmaker_trades
            WHERE ticker = %s
              AND disclosure_date >= DATE_SUB(CURDATE(), INTERVAL 90 DAY)
              AND lawmaker != %s
            ORDER BY disclosure_date DESC
            LIMIT 15
        """, (ticker, current_lawmaker))
        rows = cursor.fetchall()
        cursor.close()
        cnx.close()

        if not rows:
            return "No prior congressional trades found for this ticker in the last 90 days."

        current_price = _get_current_price(ticker)
        buys  = [r for r in rows if r["trade_type"] == "BUY"]
        sells = [r for r in rows if r["trade_type"] == "SELL"]
        lines = [f"Prior congressional trades in ${ticker} (last 90 days):"]

        if buys:
            lines.append(f"\nCORROBORATING BUYS ({len(buys)} member(s)):")
            for r in buys:
                days_ago = (date.today() - r["disclosure_date"]).days if r["disclosure_date"] else "?"
                lag_str  = f", filed {r['days_disclosure_lag']}d after trade" if r.get("days_disclosure_lag") else ""
                if r["price_at_disclosure"] and current_price:
                    pct = (current_price - r["price_at_disclosure"]) / r["price_at_disclosure"] * 100
                    price_str = f"price at disclosure ${r['price_at_disclosure']:.2f} → now ${current_price:.2f} ({pct:+.1f}%)"
                else:
                    price_str = "price data unavailable"
                lines.append(
                    f"  - {r['lawmaker']} ({r['chamber']}) {r['amount_range'] or 'amount unknown'}"
                    f" — {days_ago}d ago{lag_str} — {price_str}"
                )

        if sells:
            lines.append(f"\nCONFLICTING SELLS ({len(sells)} member(s)) — mixed signal:")
            for r in sells:
                days_ago = (date.today() - r["disclosure_date"]).days if r["disclosure_date"] else "?"
                lines.append(
                    f"  - {r['lawmaker']} ({r['chamber']}) SOLD {r['amount_range'] or 'amount unknown'}"
                    f" — {days_ago}d ago"
                )

        return "\n".join(lines)
    except Exception as e:
        print(f"[WARN] Prior trades lookup failed: {e}")
        return ""


def _get_lawmaker_track_record(lawmaker_name: str) -> str:
    try:
        cnx = _get_db_connection()
        cursor = cnx.cursor(dictionary=True)
        cursor.execute("""
            SELECT
                COUNT(*)                                                              AS total,
                AVG((price_30d_after - price_at_disclosure)
                    / price_at_disclosure * 100)                                      AS avg_30d,
                SUM(CASE WHEN price_30d_after > price_at_disclosure THEN 1 ELSE 0 END) AS wins,
                GROUP_CONCAT(DISTINCT ticker ORDER BY disclosure_date DESC
                             SEPARATOR ', ')                                          AS tickers
            FROM test_yash.lawmaker_trades
            WHERE lawmaker = %s AND trade_type = 'BUY' AND price_30d_after IS NOT NULL
        """, (lawmaker_name,))
        row = cursor.fetchone()
        cursor.close()
        cnx.close()

        if not row or not row["total"]:
            return f"No prior tracked trades for {lawmaker_name} in our database yet."

        total = row["total"]
        wins  = row["wins"] or 0
        avg   = row["avg_30d"] or 0.0
        return (
            f"{lawmaker_name}: {total} tracked BUY(s), "
            f"{wins}/{total} profitable at 30d ({wins/total*100:.0f}% hit rate), "
            f"avg 30d return {avg:+.1f}%. Tickers: {row['tickers'] or 'N/A'}."
        )
    except Exception as e:
        print(f"[WARN] Track record lookup failed: {e}")
        return ""


def _get_sector(ticker: str) -> str:
    """Fetch the sector for a ticker via yfinance."""
    ticker = _clean_ticker(ticker)
    if not ticker:
        return ""
    try:
        import yfinance as yf
        info = yf.Ticker(ticker).info
        return info.get("sector") or info.get("sectorDisp") or ""
    except Exception as e:
        print(f"[WARN] Sector lookup failed for {ticker}: {e}")
        return ""


def _get_sector_trades_context(ticker: str, sector: str, current_lawmaker: str) -> str:
    """Query DB for other members buying *different* stocks in the same sector (last 30 days)."""
    if not sector:
        return ""
    try:
        cnx = _get_db_connection()
        cursor = cnx.cursor(dictionary=True)
        cursor.execute("""
            SELECT lawmaker, ticker, trade_type, disclosure_date, amount_range
            FROM test_yash.lawmaker_trades
            WHERE sector = %s
              AND ticker != %s
              AND trade_type = 'BUY'
              AND disclosure_date >= DATE_SUB(CURDATE(), INTERVAL 30 DAY)
              AND lawmaker != %s
            ORDER BY disclosure_date DESC
            LIMIT 10
        """, (sector, ticker, current_lawmaker))
        rows = cursor.fetchall()
        cursor.close()
        cnx.close()

        if not rows:
            return ""
        lines = [f"Sector clustering — other members buying {sector} stocks (last 30 days):"]
        for r in rows:
            days_ago = (date.today() - r["disclosure_date"]).days if r["disclosure_date"] else "?"
            lines.append(
                f"  - {r['lawmaker']} BUY {r['ticker']} {r['amount_range'] or ''} — {days_ago}d ago"
            )
        return "\n".join(lines)
    except Exception as e:
        print(f"[WARN] Sector trades lookup failed: {e}")
        return ""


def _trade_exists_in_db(dedup_key: str) -> bool:
    try:
        cnx = _get_db_connection()
        cursor = cnx.cursor()
        cursor.execute(
            "SELECT 1 FROM test_yash.lawmaker_trades WHERE dedup_key = %s LIMIT 1",
            (dedup_key,)
        )
        exists = cursor.fetchone() is not None
        cursor.close()
        cnx.close()
        return exists
    except Exception:
        return False  # if DB unreachable, don't block — let it proceed


def _save_trade_to_db(trade: dict, tweet_source: str, report_path: str,
                      price_at_disclosure: float | None, days_lag: int | None,
                      sector: str = "", disclosure_date: date | None = None,
                      return_since_trade: float | None = None) -> None:
    try:
        amount_min, amount_max = _parse_amount_range(trade.get("amount_range"))
        dedup_key = (
            f"{trade.get('lawmaker','').lower()}_"
            f"{trade.get('ticker','').upper()}_"
            f"{trade.get('trade_date') or ''}"
        )
        cnx = _get_db_connection()
        cursor = cnx.cursor()
        cursor.execute("""
            INSERT IGNORE INTO test_yash.lawmaker_trades
                (dedup_key, lawmaker, chamber, party, state, ticker, trade_type,
                 amount_range, amount_min, amount_max,
                 trade_date, disclosure_date, days_disclosure_lag,
                 price_at_disclosure, confidence_score,
                 committee_assignments, sector, return_since_trade,
                 tweet_source, report_path)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
        """, (
            dedup_key,
            trade.get("lawmaker"),     trade.get("chamber"),
            trade.get("party"),        trade.get("state"),
            trade.get("ticker"),       trade.get("trade_type"),
            trade.get("amount_range"), amount_min, amount_max,
            trade.get("trade_date"),   disclosure_date or date.today(), days_lag,
            price_at_disclosure,       trade.get("confidence_score"),
            trade.get("committee_assignments", ""),
            sector,                    return_since_trade,
            tweet_source,              report_path,
        ))
        cnx.commit()
        cursor.close()
        cnx.close()
    except Exception as e:
        print(f"[WARN] DB insert failed: {e}")


# ── Sonnet analysis ────────────────────────────────────────────────────────────
def _analyze_trade(tweet_text: str, author: str,
                   committee_context: str = "",
                   prior_trades_context: str = "",
                   track_record_context: str = "",
                   legislation_context: str = "",
                   sector_context: str = "",
                   days_disclosure_lag: int | None = None,
                   tweet_date: date | None = None,
                   return_since_trade: float | None = None) -> dict | None:

    lag_note = (
        f"\nSTOCK Act disclosure lag: this trade was filed {days_disclosure_lag} day(s) after it occurred "
        f"(max allowed is 45 days). Factor in how much of the potential move may have already happened."
        if days_disclosure_lag else ""
    )

    prompt = f"""You are analyzing a U.S. lawmaker stock trade disclosure reported on Twitter by @{author}.

If this tweet does not contain a clear, specific lawmaker stock trade disclosure, return the single string NO_TRADE.

Tweet: {tweet_text}
Tweet posted on: {tweet_date.isoformat() if tweet_date else "unknown date"} — use this to correctly interpret any relative or partial dates (e.g. "May 15" means {tweet_date.year if tweet_date else "unknown"}).
{lag_note}

Committee assignments (web search):
{committee_context or "Not found — infer from available context."}

Prior congressional trades in this ticker:
{prior_trades_context or "None found in the last 90 days."}

Lawmaker track record:
{track_record_context or "No prior tracked trades in our database yet."}

Pending legislation context:
{legislation_context or "No relevant pending legislation found."}

Sector clustering context:
{sector_context or "No other members found buying stocks in the same sector in the last 30 days."}

Stock move since trade date:
{f"The stock has moved {return_since_trade:+.1f}% from the trade date to today's disclosure. Factor this heavily — if a large portion of the move has already been realised, the remaining upside for a follower is reduced and confidence should be discounted accordingly." if return_since_trade is not None else "Return since trade date: unknown (trade date not available)."}

Provide a comprehensive analysis as a JSON object with these exact keys:
{{
  "lawmaker": "full name",
  "chamber": "Senate or House",
  "party": "R or D",
  "state": "2-letter state code e.g. TX",
  "ticker": "TICKER uppercase",
  "trade_type": "BUY or SELL",
  "amount_range": "as stated in tweet, or null",
  "trade_date": "YYYY-MM-DD if mentioned, else null",
  "company_overview": "2-3 sentences on what the company does and its market position",
  "profitability": "Is the company profitable? Key highlights in 1-2 sentences",
  "rationale": "Why might this lawmaker have an information edge? Be specific: committees, bills they sponsor or vote on, geographic ties, industry connections",
  "insider_likelihood": "Analytical paragraph weighing ALL available context: committee overlap, disclosure lag and remaining upside, corroborating buys and how stale they are, whether the stock has already moved, conflicting sells from other members, and this lawmaker's historical hit rate",
  "confidence_score": <integer 0-100>,
  "committee_assignments": "one-line summary of confirmed assignments or 'unconfirmed'",
  "one_pager": "250-300 word no-nonsense investor summary. Cover: (1) committee overlap and what it means concretely, (2) whether corroborating buys are fresh or stale and how much the stock has moved since, (3) remaining upside thesis, (4) any conflicting sell signals, (5) lawmaker track record if available, (6) clear actionable take on whether to follow the trade and how to size it"
}}

Confidence score guidance — consider ALL factors together, not in isolation:
- 70-100: Direct committee oversight of this industry + pending legislation they control + fresh corroborating buys with little price movement yet
- 40-69: Indirect ties, or corroborating buys but stock already moved significantly, or suspicious timing without confirmed committee link
- 0-39: No obvious information edge, conflicting sells from other members, or disclosure so stale the move is likely priced in
- Explicitly discount if: disclosure lag > 30 days AND stock has already moved > 15%
- Explicitly boost if: multiple fresh corroborating buys (< 2 weeks old) AND stock still flat

Return ONLY the JSON object or NO_TRADE — no other text."""

    msg = _with_retry(lambda: _anthropic.messages.create(
        model="claude-sonnet-4-6",
        max_tokens=2000,
        messages=[{"role": "user", "content": prompt}],
    ))
    text = msg.content[0].text.strip()
    if text.upper().startswith("NO_TRADE"):
        return None
    text = re.sub(r"^```(?:json)?\n?", "", text)
    text = re.sub(r"\n?```$", "", text)
    try:
        return json.loads(text)
    except json.JSONDecodeError:
        print(f"[WARN] Could not parse Sonnet response as JSON:\n{text[:300]}")
        return None


# ── Report ─────────────────────────────────────────────────────────────────────
def _save_report(trade: dict) -> str:
    os.makedirs(REPORTS_DIR, exist_ok=True)
    ts       = datetime.now().strftime("%Y%m%d_%H%M%S")
    ticker   = trade.get("ticker", "UNK")
    lawmaker = re.sub(r"\s+", "_", trade.get("lawmaker", "Unknown"))
    fpath    = os.path.join(REPORTS_DIR, f"{ts}_{lawmaker}_{ticker}.txt")

    score = trade.get("confidence_score", 0)
    bar   = "█" * (score // 10) + "░" * (10 - score // 10) if isinstance(score, int) else "?"
    party = trade.get("party", "?")
    state = trade.get("state", "?")

    with open(fpath, "w") as f:
        f.write(f"{'=' * 72}\n  LAWMAKER TRADE ALERT\n")
        f.write(f"  {trade.get('lawmaker','?')} ({party}-{state}, {trade.get('chamber','?')})  |  "
                f"{trade.get('trade_type','?')} {ticker}  |  {trade.get('amount_range','?')}\n")
        f.write(f"{'=' * 72}\n\n")
        f.write(f"INSIDER CONFIDENCE SCORE: {score}/100  [{bar}]\n")
        f.write(f"COMMITTEES: {trade.get('committee_assignments','unconfirmed')}\n\n")
        f.write(f"COMPANY OVERVIEW\n{'─'*40}\n{trade.get('company_overview','')}\n\n")
        f.write(f"PROFITABILITY\n{'─'*40}\n{trade.get('profitability','')}\n\n")
        f.write(f"WHY THIS LAWMAKER?\n{'─'*40}\n{trade.get('rationale','')}\n\n")
        f.write(f"INSIDER LIKELIHOOD ASSESSMENT\n{'─'*40}\n{trade.get('insider_likelihood','')}\n\n")
        f.write(f"{'─'*72}\n  ONE PAGER\n{'─'*72}\n{trade.get('one_pager','')}\n")
    return fpath


# ── Notifications ──────────────────────────────────────────────────────────────
def _send_ntfy(lawmaker: str, chamber: str, party: str, state: str,
               trade_type: str, ticker: str, amount: str, score: int | str) -> None:
    if not NTFY_TOPIC:
        return
    ntfy_url = os.environ.get("NTFY_URL", "https://ntfy.sh")
    priority = ("urgent" if isinstance(score, int) and score >= 70 else
                "high"   if isinstance(score, int) and score >= 40 else "default")
    try:
        requests.post(
            f"{ntfy_url}/{NTFY_TOPIC}",
            data=f"{amount}  |  Insider Score: {score}/100",
            headers={
                "Title":    f"{lawmaker} ({party}-{state}, {chamber}) - {trade_type} {ticker}",
                "Priority": priority,
                "Tags":     "money_with_wings,capitol_dome" if trade_type == "BUY"
                            else "money_with_wings,chart_with_downwards_trend",
            },
            timeout=5,
        )
    except Exception as e:
        print(f"[WARN] ntfy notification failed: {e}")


def _send_email(trade: dict, report_path: str = "") -> None:
    lawmaker   = trade.get("lawmaker", "?")
    chamber    = trade.get("chamber", "?")
    party      = trade.get("party", "?")
    state      = trade.get("state", "?")
    ticker     = trade.get("ticker", "?")
    trade_type = trade.get("trade_type", "?")
    amount     = trade.get("amount_range") or "not disclosed"
    score      = trade.get("confidence_score", "?")
    bar        = "█" * (score // 10) + "░" * (10 - score // 10) if isinstance(score, int) else "?"
    committees = trade.get("committee_assignments", "unconfirmed")

    affiliation = f"{party}-{state}, " if party not in ("?", "") and state not in ("?", "") else ""
    subject = f"Lawmaker Trade Alert — {lawmaker} ({affiliation}{chamber}) {trade_type} ${ticker} | Score: {score}/100"

    def row(label, value):
        return f"<br><b>{label}:</b> {value}"

    def section(title, body):
        return f"<br><br><b>— {title} —</b><br>{body.replace(chr(10), '<br>')}"

    html  = "<html><body>"
    html += "<br><h3>Lawmaker Trade Alert</h3>"
    html += row("Lawmaker",      f"{lawmaker} ({party}-{state}, {chamber})")
    html += row("Trade",         f"{trade_type} ${ticker}")
    html += row("Amount",        amount)
    html += row("Committees",    committees)
    html += row("Insider Score", f"{score}/100  [{bar}]")
    html += "<br><hr>"
    html += section("Company Overview",   trade.get("company_overview", ""))
    html += section("Profitability",      trade.get("profitability", ""))
    html += section("Why This Lawmaker?", trade.get("rationale", ""))
    html += section("Insider Likelihood", trade.get("insider_likelihood", ""))
    html += "<br><hr>"
    html += section("One Pager",          trade.get("one_pager", ""))
    html += "</body></html>"

    try:
        with smtplib.SMTP(_SMTP_HOST, _SMTP_PORT) as server:
            server.starttls()
            server.login(_EMAIL_SENDER, _EMAIL_PASS)

            # ICE chat — HTML only, no attachment
            for receiver in _EMAIL_RECIPIENTS:
                msg = MIMEMultipart("alternative")
                msg["From"]    = _EMAIL_SENDER
                msg["To"]      = receiver
                msg["Subject"] = subject
                msg.attach(MIMEText(html, "html"))
                server.sendmail(_EMAIL_SENDER, receiver, msg.as_string())

            # Marathon addresses — same HTML + report as attachment
            if report_path and os.path.exists(report_path):
                with open(report_path, "rb") as f:
                    report_bytes = f.read()
                for receiver in _EMAIL_RECIPIENTS_ATTACHMENT:
                    msg = MIMEMultipart("mixed")
                    msg["From"]    = _EMAIL_SENDER
                    msg["To"]      = receiver
                    msg["Subject"] = subject
                    msg.attach(MIMEText(html, "html"))
                    attachment = MIMEApplication(report_bytes, Name=os.path.basename(report_path))
                    attachment["Content-Disposition"] = f'attachment; filename="{os.path.basename(report_path)}"'
                    msg.attach(attachment)
                    server.sendmail(_EMAIL_SENDER, receiver, msg.as_string())
    except Exception as e:
        print(f"[WARN] Email failed: {e}")


# ── Logging ────────────────────────────────────────────────────────────────────
def _append_log(row: dict) -> None:
    file_exists = os.path.exists(LOG_FILE)
    with open(LOG_FILE, "a", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=[
            "timestamp", "lawmaker", "chamber", "ticker",
            "trade_type", "amount_range", "confidence_score", "report_path",
        ])
        if not file_exists:
            writer.writeheader()
        writer.writerow(row)


# ── Per-ticker pipeline ────────────────────────────────────────────────────────
async def _process_single_ticker(
    tweet: dict,
    lawmaker_name: str,
    chamber_hint: str,           # "House" or "Senate" from Haiku
    ticker: str,
    trade_date_str: str | None,
    tweet_date: date,
    known_lag: int | None,       # lag already established before this call (from Haiku or scraper)
) -> None:
    loop       = asyncio.get_running_loop()
    author     = tweet["author"]
    tweet_text = tweet["text"]

    early_key = f"{lawmaker_name.lower()}_{ticker}"
    if early_key in _seen_trades or early_key in _pending_trades:
        print(f"         [{author}] {lawmaker_name} / {ticker} already processed — skipped")
        return
    _pending_trades.add(early_key)

    try:
        # Context lookups — all concurrent
        (committee_context,
         prior_trades_context,
         track_record_context,
         legislation_context,
         sector) = await asyncio.gather(
            loop.run_in_executor(None, lambda: _lookup_committees(lawmaker_name)),
            loop.run_in_executor(None, lambda: _get_prior_trades_context(ticker, lawmaker_name)),
            loop.run_in_executor(None, lambda: _get_lawmaker_track_record(lawmaker_name)),
            loop.run_in_executor(None, lambda: _lookup_pending_legislation(ticker, ticker)),
            loop.run_in_executor(None, lambda: _get_sector(ticker)),
        )
        sector_context = await loop.run_in_executor(
            None, lambda: _get_sector_trades_context(ticker, sector, lawmaker_name)
        )

        # Scrape trade date from congressional filing if Haiku didn't find one
        actual_trade_date_str = trade_date_str
        if not actual_trade_date_str:
            scraped_date = await loop.run_in_executor(
                None, lambda: _get_trade_date_from_filing(lawmaker_name, chamber_hint, ticker)
            )
            if scraped_date:
                actual_trade_date_str = scraped_date
                try:
                    scraped_lag = (tweet_date - date.fromisoformat(scraped_date)).days
                    if scraped_lag > 90:
                        print(f"         [{author}] {lawmaker_name}/{ticker} scraped date {scraped_date} is {scraped_lag}d old (>90d) — skipped")
                        return
                    known_lag = scraped_lag
                except ValueError:
                    pass

        # Compute stock return from trade date to now
        return_since_trade: float | None = None
        if actual_trade_date_str:
            try:
                trade_dt    = date.fromisoformat(actual_trade_date_str)
                price_trade = await loop.run_in_executor(None, lambda: _get_price_on_date(ticker, trade_dt))
                price_now   = await loop.run_in_executor(None, lambda: _get_current_price(ticker))
                if price_trade and price_now and price_trade > 0:
                    return_since_trade = (price_now - price_trade) / price_trade * 100
            except Exception:
                pass

        trade = await loop.run_in_executor(None, lambda: _analyze_trade(
            tweet_text, author,
            committee_context, prior_trades_context,
            track_record_context, legislation_context,
            sector_context, known_lag, tweet_date, return_since_trade,
        ))
        if not trade:
            print(f"         [{author}] Sonnet returned NO_TRADE for {ticker} — skipped")
            return

        trade_ticker = _clean_ticker(trade.get("ticker")) or ticker
        if not trade_ticker or trade_ticker == "UNKNOWN":
            print(f"         [{author}] ticker unresolvable — skipped")
            return

        # Compute final lag from Sonnet's trade_date
        days_lag: int | None = known_lag
        sonnet_trade_date = trade.get("trade_date")
        if sonnet_trade_date:
            try:
                lag = (tweet_date - date.fromisoformat(sonnet_trade_date)).days
                if lag >= 0:
                    days_lag = lag
            except ValueError:
                pass

        # Skip stale trades — if we now know the trade is >90 days old, drop it
        if days_lag is not None and days_lag > 90:
            print(f"         [{author}] {lawmaker_name} / {trade_ticker} trade is {days_lag}d old (>90d threshold) — skipped")
            return

        dedup_key = (
            f"{(trade.get('lawmaker') or '').lower()}_"
            f"{trade_ticker}_"
            f"{trade.get('trade_date') or ''}"
        )
        if dedup_key in _seen_trades:
            return
        # Also check DB — catches duplicates after an agent restart when memory is cleared
        if await loop.run_in_executor(None, lambda: _trade_exists_in_db(dedup_key)):
            print(f"         [{author}] {trade_ticker} already in DB — skipped")
            _seen_trades[dedup_key] = datetime.now()  # repopulate memory so next check is free
            _seen_trades[early_key] = datetime.now()
            return
        _seen_trades[dedup_key] = datetime.now()
        _seen_trades[early_key] = datetime.now()

        price_at_disclosure = await loop.run_in_executor(None, lambda: _get_current_price(trade_ticker))
        report_path         = await loop.run_in_executor(None, lambda: _save_report(trade))
        await loop.run_in_executor(None, lambda: _save_trade_to_db(
            trade, author, report_path, price_at_disclosure, days_lag,
            sector, tweet_date, return_since_trade
        ))

        ts_str     = datetime.now().strftime("%H:%M:%S")
        score      = trade.get("confidence_score", "?")
        lawmaker   = trade.get("lawmaker") or "?"
        chamber    = trade.get("chamber") or "?"
        party      = trade.get("party") or "?"
        state      = trade.get("state") or "?"
        trade_type = trade.get("trade_type") or "?"
        amount     = trade.get("amount_range") or "not disclosed"
        bar        = "█" * (score // 10) if isinstance(score, int) else "?"

        print(f"[{ts_str}] {lawmaker} ({party}-{state}, {chamber}) | {trade_type} {trade_ticker} | {amount} | Score: {score}/100 [{bar}]")
        print(f"         {report_path}\n")

        _send_ntfy(lawmaker, chamber, party, state, trade_type, trade_ticker, amount, score)
        await loop.run_in_executor(None, lambda: _send_email(trade, report_path))
        _append_log({
            "timestamp":        ts_str,
            "lawmaker":         lawmaker,
            "chamber":          chamber,
            "ticker":           trade_ticker,
            "trade_type":       trade_type,
            "amount_range":     amount,
            "confidence_score": score,
            "report_path":      report_path,
        })

    finally:
        _pending_trades.discard(early_key)


# ── Attribution pipeline ───────────────────────────────────────────────────────
async def process_tweet(tweet: dict) -> None:
    loop             = asyncio.get_running_loop()
    tweet_id         = tweet["id"]
    tweet_text       = tweet["text"]
    author           = tweet["author"]
    tweet_created_at = tweet.get("created_at")
    tweet_date       = tweet_created_at.date() if tweet_created_at else date.today()

    # Step 1 — Haiku filter: returns lawmaker + list of tickers + optional trade_date
    extracted = await loop.run_in_executor(None, lambda: _filter_and_extract(tweet_text))
    _seen_tweet_ids[tweet_id] = datetime.now()
    if not extracted:
        print(f"         [{author}] not a new trade — skipped")
        return

    lawmaker_name  = extracted.get("lawmaker") or ""
    chamber_hint   = extracted.get("chamber") or ""
    tickers        = [_clean_ticker(t) for t in (extracted.get("tickers") or [])]
    tickers        = [t for t in tickers if t]
    trade_date_str = extracted.get("trade_date")

    if not tickers:
        print(f"         [{author}] no valid tickers extracted — skipped")
        return

    # Step 2 — Stale check from Haiku date (saves Sonnet cost if trade is clearly old)
    known_lag: int | None = None
    if trade_date_str:
        try:
            known_lag = (tweet_date - date.fromisoformat(trade_date_str)).days
            if known_lag > 90:
                print(f"         [{author}] {lawmaker_name} trade is {known_lag}d old (>90d) — skipped")
                return
            if known_lag < 0:
                known_lag = None  # date in future — discard
        except ValueError:
            pass

    # Step 3 — If no date from Haiku, try scraping the tweet link for a trade date
    if known_lag is None:
        scraped_lag = await loop.run_in_executor(None, lambda: _scrape_trade_date(tweet_text, tweet_date))
        if scraped_lag is not None:
            if scraped_lag > 90:
                print(f"         [{author}] {lawmaker_name} scraped trade date is {scraped_lag}d old (>90d) — skipped")
                return
            known_lag = scraped_lag

    # Step 4 — Spawn one full analysis per ticker concurrently
    if len(tickers) > 1:
        print(f"         [{author}] {lawmaker_name} — {len(tickers)} tickers: {', '.join(tickers)}")

    results = await asyncio.gather(
        *[_process_single_ticker(tweet, lawmaker_name, chamber_hint, t, trade_date_str, tweet_date, known_lag)
          for t in tickers],
        return_exceptions=True,
    )
    for r in results:
        if isinstance(r, Exception):
            print(f"[ERROR] Ticker processing failed: {r}")


# ── Poll loop ──────────────────────────────────────────────────────────────────
_first_poll = True  # use last-poll file on startup; normal overlap thereafter

async def poll_twitter() -> None:
    global _first_poll
    loop        = asyncio.get_running_loop()
    from_clause = " OR ".join(f"from:{a}" for a in LAWMAKER_TRADE_ACCOUNTS)
    query       = f"({from_clause}) lang:en -is:retweet"

    if _first_poll:
        start_time = _load_last_poll()
        gap_hours  = (datetime.now(timezone.utc) - start_time).total_seconds() / 3600
        print(f"[STARTUP] Catching up from {start_time.strftime('%Y-%m-%d %H:%M UTC')} "
              f"({gap_hours:.1f}h of tweets)")
        _first_poll = False
    else:
        start_time = datetime.now(timezone.utc) - timedelta(minutes=LOOKBACK_MINUTES)

    try:
        response = await loop.run_in_executor(
            None,
            lambda: _twitter.search_recent_tweets(
                query=query,
                start_time=start_time,
                max_results=TWITTER_MAX_RESULTS,
                tweet_fields=["created_at", "text", "author_id"],
                sort_order="recency",
            ),
        )
    except Exception as e:
        print(f"[WARN] Twitter search failed: {e}")
        return

    _purge_dedup_caches()
    tweets = _format_tweets(response)
    if not tweets:
        _save_last_poll()
        return

    ts_str = datetime.now().strftime("%H:%M:%S")
    print(f"[{ts_str}] {len(tweets)} new tweet(s) from lawmaker-trade accounts — analyzing...")

    results = await asyncio.gather(*[process_tweet(t) for t in tweets], return_exceptions=True)
    for r in results:
        if isinstance(r, Exception):
            print(f"[ERROR] Tweet processing failed: {r}")
    _save_last_poll()


# ── Main ───────────────────────────────────────────────────────────────────────
def _run_backfill() -> None:
    """Fill in price_7d_after and price_30d_after for trades old enough."""
    try:
        import mysql.connector
        cnx    = _get_db_connection()
        cursor = cnx.cursor(dictionary=True)
        updated = 0
        for days, col in [(7, "price_7d_after"), (30, "price_30d_after")]:
            cursor.execute(f"""
                SELECT id, ticker, disclosure_date
                FROM test_yash.lawmaker_trades
                WHERE price_at_disclosure IS NOT NULL
                  AND {col} IS NULL
                  AND disclosure_date <= CURDATE() - INTERVAL {days} DAY
                ORDER BY disclosure_date DESC LIMIT 200
            """)
            for row in cursor.fetchall():
                target = row["disclosure_date"] + timedelta(days=days)
                price  = _get_current_price_on_date(row["ticker"], target)
                if price is not None:
                    cursor.execute(
                        f"UPDATE test_yash.lawmaker_trades SET {col} = %s WHERE id = %s",
                        (price, row["id"]),
                    )
                    cnx.commit()
                    updated += 1
        cursor.close()
        cnx.close()
        if updated:
            print(f"[BACKFILL] {updated} price(s) filled")
    except Exception as e:
        print(f"[WARN] Backfill failed: {e}")


def _get_current_price_on_date(ticker: str, target: date) -> float | None:
    """Return closing price on or just after target date."""
    try:
        bars = get_data_from_polygon(
            ticker,
            from_date_=datetime.combine(target, datetime.min.time()),
            multiplier=1,
            timespan="day",
        )
        if bars is not None and not bars.empty:
            return float(bars["close"].iloc[0])
    except Exception:
        pass
    return None


async def main() -> None:
    global _twitter
    print("Lawmaker Trade Alert Agent")
    print(f"Monitoring: {', '.join('@' + a for a in LAWMAKER_TRADE_ACCOUNTS)}")
    print(f"Poll interval: {POLL_INTERVAL // 60} min  |  Reports: {REPORTS_DIR}\n")

    _twitter = tweepy.Client(bearer_token=os.environ["TWITTER_BEARER_TOKEN"])

    # Load cached user map — fetch from Twitter once if it doesn't exist yet
    global _user_map
    _user_map = _load_user_map()
    if not _user_map:
        _user_map = _fetch_and_cache_user_map(_twitter)

    loop             = asyncio.get_running_loop()
    last_backfill_dt = datetime.min  # run immediately on startup

    while True:
        await poll_twitter()

        # Run backfill once on startup then every 24 hours
        if (datetime.now() - last_backfill_dt).total_seconds() >= 86400:
            await loop.run_in_executor(None, _run_backfill)
            last_backfill_dt = datetime.now()

        await asyncio.sleep(POLL_INTERVAL)


if __name__ == "__main__":
    asyncio.run(main())
