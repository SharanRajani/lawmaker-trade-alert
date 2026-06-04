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
# ]
# ///

"""
One-time database initialization script.
Pulls the last 30 days of @QuiverQuant tweets via full-archive search,
runs each through the full agent pipeline, and seeds test_yash.lawmaker_trades.

Run ONCE before starting the main agent:
    uv run init_database.py

Uses search_all_tweets (full archive) — requires call-based billing.
"""

import asyncio
import os
import sys
import time
from datetime import datetime, timedelta, timezone

sys.path.insert(0, os.path.dirname(__file__))
import lawmaker_trade_alert as agent

import tweepy

LOOKBACK_DAYS       = 180
INIT_ACCOUNT        = "QuiverQuant"
SLEEP_BETWEEN_PAGES = 1.5  # seconds — respect rate limits


async def main():
    # Suppress all notifications during init — no emails or push alerts
    agent._send_ntfy  = lambda *a, **kw: None
    agent._send_email = lambda *a, **kw: None
    print("Notifications suppressed for init run.\n")

    # Clear last_poll so the main agent starts fresh after this
    if os.path.exists(agent._LAST_POLL_FILE):
        os.remove(agent._LAST_POLL_FILE)
        print(f"Cleared .last_poll")

    client = tweepy.Client(bearer_token=os.environ["TWITTER_BEARER_TOKEN"])

    start_time = datetime.now(timezone.utc) - timedelta(days=LOOKBACK_DAYS)
    query      = f"from:{INIT_ACCOUNT} lang:en -is:retweet"

    print(f"Fetching @{INIT_ACCOUNT} tweets from {start_time.strftime('%Y-%m-%d')} to now...")
    print("Processing each through the full pipeline (Haiku → context → Sonnet → DB)\n")

    tweet_kwargs = dict(
        tweet_fields=["created_at", "text", "author_id"],
        expansions=["author_id"],
        user_fields=["username"],
        sort_order="recency",
        max_results=100,
    )

    total_fetched   = 0
    total_processed = 0
    page_num        = 0

    for response in tweepy.Paginator(
        client.search_all_tweets,
        query=query,
        start_time=start_time,
        **tweet_kwargs,
        limit=50,  # max 50 pages × 100 results = 5000 tweets max
    ):
        page_num += 1
        if not response.data:
            break

        tweets = agent._format_tweets(response)
        total_fetched += len(response.data)

        if not tweets:
            print(f"  Page {page_num}: {len(response.data)} fetched, all already seen — skipping")
            time.sleep(SLEEP_BETWEEN_PAGES)
            continue

        print(f"  Page {page_num}: {len(response.data)} fetched, {len(tweets)} new — analyzing...")

        results = await asyncio.gather(
            *[agent.process_tweet(t) for t in tweets],
            return_exceptions=True,
        )

        for r in results:
            if isinstance(r, Exception):
                print(f"  [ERROR] {r}")
            else:
                total_processed += 1

        time.sleep(SLEEP_BETWEEN_PAGES)

    print(f"\n{'='*60}")
    print(f"  Init complete.")
    print(f"  Tweets fetched:    {total_fetched}")
    print(f"  Tweets processed:  {total_processed}")
    print(f"  Check test_yash.lawmaker_trades for results.")
    print(f"{'='*60}")
    # Write last_poll so the main agent starts from now, not 6 days ago
    agent._save_last_poll()
    print(f"\nNow run: uv run lawmaker_trade_alert.py")


if __name__ == "__main__":
    asyncio.run(main())
