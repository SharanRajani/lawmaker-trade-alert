# /// script
# requires-python = ">=3.10"
# dependencies = ["tweepy>=4.0", "python-dotenv"]
# ///

import os
from datetime import datetime, timezone
from dotenv import load_dotenv
import tweepy

load_dotenv(os.path.join(os.path.dirname(__file__), ".env"))

ACCOUNTS = [
    "QuiverQuant",
    "GovStockTracker",
    "capitol2iq",
    "BeatTheInsider",
]

client = tweepy.Client(bearer_token=os.environ["TWITTER_BEARER_TOKEN"])

for handle in ACCOUNTS:
    try:
        user = client.get_user(username=handle)
        if not user.data:
            print(f"@{handle:<20} NOT FOUND")
            continue
        tweets = client.get_users_tweets(
            user.data.id,
            max_results=5,
            tweet_fields=["created_at"],
            exclude=["retweets", "replies"],
        )
        if not tweets.data:
            print(f"@{handle:<20} NO TWEETS")
            continue
        latest = tweets.data[0].created_at
        days_ago = (datetime.now(timezone.utc) - latest).days
        status = "✅ ACTIVE" if days_ago <= 30 else ("⚠️  SLOW" if days_ago <= 180 else "❌ DORMANT")
        print(f"@{handle:<20} {status}  last tweet: {latest.strftime('%Y-%m-%d')} ({days_ago}d ago)")
    except Exception as e:
        print(f"@{handle:<20} ERROR: {e}")
