# Lawmaker Trade Alert Agent

An autonomous multi-step AI agent that monitors U.S. congressional stock trade disclosures in real time, enriches each trade with deep context from multiple sources, scores insider trading likelihood using Claude, and delivers instant alerts with a full one-page analysis.

Built as a demonstration of production-grade agentic workflow design — multi-step reasoning, parallel tool use, LLM routing, persistent state, and graceful degradation.

---

## What it does

Every 5 minutes, the agent polls Twitter accounts that report new STOCK Act filings. When a lawmaker trade is detected, it runs a 7-step pipeline:

```
Twitter Poll
    ↓
Haiku filter — is this a new trade or a retrospective? (cheap gate)
    ↓
Early dedup — already seen? skip before spending on Sonnet
    ↓
5 context lookups run concurrently:
    ├── Committee assignments (DuckDuckGo web search)
    ├── Prior congressional trades in same ticker (MySQL + Polygon returns)
    ├── Lawmaker historical trade accuracy (MySQL)
    ├── Pending legislation in this sector (DuckDuckGo)
    └── Sector classification (yfinance) → sector clustering query
    ↓
Congressional filing PDF scraper (if trade date missing from tweet)
    → disclosures-clerk.house.gov → pdfplumber → exact transaction date
    ↓
Sonnet analysis — full confidence scoring with all context
    ↓
Save + Notify (MySQL · report file · ntfy push · email)
```

**Sample terminal output:**
```
[09:26:51] Markwayne Mullin (R-OK, Senate) | BUY RTX | $50,001-$100,000 | Score: 72/100 [███████]
           /reports/20260601_092651_Markwayne_Mullin_RTX.txt
```

**Sample confidence score reasoning Sonnet produces:**
> *"Mullin sits on Senate Armed Services Committee — direct oversight of Raytheon's primary revenue source. 2 other members bought defense contractors in the last 14 days with stock flat since. No corroborating sells. Disclosure lag 8 days — move not yet priced in. Confidence: 72/100."*

---

## Architecture — agentic design patterns

### 1. LLM routing (Haiku → Sonnet)
The pipeline uses two models with different cost/capability profiles. Haiku ($0.0001/call) acts as a pre-filter — it extracts structured fields and rejects retrospectives before the expensive Sonnet call ($0.01/call). On a busy day with 30 tweets, Haiku filters ~25 of them for ~$0.01 total vs $0.30 if Sonnet handled everything.

### 2. Concurrent async context enrichment
All 5 context lookups run in parallel via `asyncio.gather` + `loop.run_in_executor`. Wall time for this step is dominated by the slowest single call (~2s) rather than the sum (~10s). Each lookup is independently fault-tolerant — one failure doesn't block the others.

### 3. Three-layer dedup
```
Layer 1: _seen_tweet_ids   (memory, 48h TTL) — same tweet ID twice
Layer 2: _pending_trades   (memory, cleared after processing) — concurrent duplicates
Layer 3: _trade_exists_in_db() (DB check) — survives agent restarts
```
The DB layer is critical: on restart, memory clears but the database persists — without it, every restart would re-alert on all trades seen in the last 6 days.

### 4. Stale trade detection (two paths)
Some tweets don't include the original trade date — lawmakers have 45 days to file. Stale trades (>90 days old) are silently discarded to avoid alerting on moves that are already priced in.

- **Path A:** Trade date in tweet → Haiku extracts it → immediate stale check (free, no Sonnet cost)
- **Path B:** No date in tweet → scrape House Clerk filing PDFs → parse pdfplumber → check staleness before Sonnet

### 5. Congressional filing PDF scraper
When the tweet doesn't include the transaction date, the agent:
1. POSTs to `disclosures-clerk.house.gov` to find PTR (Periodic Transaction Report) filings by lawmaker name
2. Downloads the relevant PDF
3. Uses pdfplumber to extract text, finds lines containing the ticker, regex-extracts `MM/DD/YYYY` dates
4. Returns the actual transaction date

This was verified against 10 real House filings — 4/10 exact matches, 6/10 misses (image-based PDFs not parseable with text extraction).

### 6. Return-since-trade context
For every trade with a known trade date, the agent computes:
```
return_since_trade = (price_today - price_on_trade_date) / price_on_trade_date × 100
```
This is passed to Sonnet as context: *"Stock has moved +18.3% since the trade date — factor in remaining upside."* A lawmaker buying before a +40% run is a much weaker follow signal than one whose trade is still flat.

### 7. Persistent track record
The MySQL table stores `price_7d_after` and `price_30d_after` (filled by a daily backfill job that queries Polygon historical bars). Over time, this builds a per-lawmaker accuracy record — e.g., *"Mullin: 8 tracked BUYs, 6/8 profitable at 30d (75% hit rate), avg +14.2%"* — which feeds directly into Sonnet's confidence scoring.

### 8. Sector clustering
Beyond per-ticker corroboration, the agent checks whether multiple members are buying **different stocks in the same sector** in the last 30 days. Three lawmakers buying defense contractors in the same week — even across $LMT, $RTX, $GD — is a stronger sector-level signal than any single ticker.

---

## Multi-stock tweet handling

A single STOCK Act disclosure can cover multiple tickers (e.g. *"Rep. Gottheimer bought SNDK, MU, AMD, PANW"*). The agent spawns one full independent analysis per ticker, all running concurrently:

```python
results = await asyncio.gather(*[
    _process_single_ticker(tweet, lawmaker, chamber, ticker, ...)
    for ticker in tickers
])
```

Each ticker gets its own confidence score, report file, and notification.

---

## Notification delivery

| Channel | Recipient | Content |
|---|---|---|
| ntfy push | Phone app | Title + score + amount, priority scales with confidence |
| ICE chat email | Trading desk | Full HTML analysis |
| Marathon email | Trading desk | Same HTML + report `.txt` attached |

Priority mapping: `urgent` (score ≥70) · `high` (score ≥40) · `default` (<40)

---

## Stack

| Component | Technology |
|---|---|
| LLM routing | `claude-haiku-4-5` (filter) + `claude-sonnet-4-6` (analysis) |
| Async runtime | Python asyncio + ThreadPoolExecutor |
| Twitter ingestion | tweepy v4 (full-archive search) |
| Web search | DuckDuckGo (`ddgs`) |
| Market data | Polygon.io via `massive` client |
| Database | MySQL (self-hosted) |
| PDF parsing | pdfplumber |
| HTML parsing | BeautifulSoup4 |
| Push notifications | ntfy.sh |
| Email | smarshmail SMTP |
| Sector data | yfinance |
| Runtime | `uv` with PEP 723 inline script metadata |

---

## Setup

### Requirements
- Python 3.10+
- `uv` ([install](https://docs.astral.sh/uv/))
- MySQL database with the schema below
- API keys: Anthropic, Twitter/X (full-archive access), Polygon.io

### Install & run
```bash
# Clone and navigate
cd Lawmaker_Trade_Alert

# Copy and fill in credentials
cp .env.example .env

# Seed the database with 6 months of historical trades
uv run init_database.py

# Run the agent
uv run lawmaker_trade_alert.py
```

No `pip install` or virtual environment management needed — `uv` handles everything via PEP 723 inline script metadata at the top of each file.

### Database schema
```sql
CREATE TABLE lawmaker_trades (
    id                    INT AUTO_INCREMENT PRIMARY KEY,
    dedup_key             VARCHAR(200) UNIQUE,
    lawmaker              VARCHAR(100),
    chamber               VARCHAR(10),
    party                 CHAR(1),
    state                 VARCHAR(2),
    ticker                VARCHAR(20),
    trade_type            VARCHAR(10),
    amount_range          VARCHAR(100),
    amount_min            INT,
    amount_max            INT,
    trade_date            DATE,
    disclosure_date       DATE,
    days_disclosure_lag   INT,
    price_at_disclosure   FLOAT,
    price_7d_after        FLOAT,
    price_30d_after       FLOAT,
    confidence_score      INT,
    committee_assignments TEXT,
    sector                VARCHAR(50),
    return_since_trade    FLOAT,
    tweet_source          VARCHAR(50),
    report_path           VARCHAR(500),
    created_at            TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
```

### ntfy setup
1. Install the [ntfy app](https://ntfy.sh) (iOS/Android)
2. Subscribe to your chosen topic name
3. Set `NTFY_TOPIC=your-topic-name` in `.env`

---

## Files

| File | Purpose |
|---|---|
| `lawmaker_trade_alert.py` | Main agent — entry point |
| `init_database.py` | One-time 6-month historical seed via Twitter full-archive |
| `backfill_prices.py` | Daily job to fill `price_7d_after` / `price_30d_after` (also runs inside main agent) |
| `check_accounts.py` | Verify Twitter account activity before adding to watchlist |
| `test_agent.py` | Full test suite — unit + live API + end-to-end |
| `test_stockact_scraper.py` | Standalone congressional filing scraper test |
| `.env.example` | Credential template |

---

## Sample output

**Terminal:**
```
[STARTUP] Catching up from 2026-05-28 14:30 UTC (48.2h of tweets)
[BACKFILL] 4 price(s) filled

[09:26:51] Markwayne Mullin (R-OK, Senate) | BUY RTX | $50,001 - $100,000 | Score: 72/100 [███████]
           /reports/20260601_092651_Markwayne_Mullin_RTX.txt

[09:27:19] Josh Gottheimer (D-NJ, House) — 4 tickers: SNDK, MU, AMD, PANW
         [QuiverQuant] Josh Gottheimer/MU scraped date 2024-12-16 is 535d old (>90d) — skipped
[09:27:22] Josh Gottheimer (D-NJ, House) | BUY SNDK | not disclosed | Score: 52/100 [█████]
[09:27:22] Josh Gottheimer (D-NJ, House) | BUY AMD | not disclosed | Score: 22/100 [██]

[09:41:50] Tim Walberg trade is 482d old (>90d) — skipped
```

**Report file excerpt:**
```
========================================================================
  LAWMAKER TRADE ALERT
  Markwayne Mullin (R-OK, Senate)  |  BUY RTX  |  $50,001 - $100,000
========================================================================

INSIDER CONFIDENCE SCORE: 72/100  [███████░░░]
COMMITTEES: Senate Armed Services Committee; Senate Energy and Natural Resources

COMPANY OVERVIEW
────────────────────────────────────────
Raytheon Technologies is a global aerospace and defense company...

WHY THIS LAWMAKER?
────────────────────────────────────────
Mullin sits on Senate Armed Services Committee — direct oversight of
defense procurement budgets that are Raytheon's primary revenue driver...
```

---

## Notes on v2

This version (v1) uses Twitter as the data source. A v2 revamp replaces Twitter polling with the [QuiverQuant congressional trading API](https://api.quiverquant.com/datasets/congress-trades) ($30/month), which provides structured trade data with transaction dates, amounts, and chamber always present — eliminating the need for Haiku filtering, PDF scraping, and tweet text parsing.
