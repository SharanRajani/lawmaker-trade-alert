# /// script
# requires-python = ">=3.10"
# dependencies = [
#   "mysql-connector-python",
#   "massive>=2.4.0",
#   "pandas",
#   "numpy",
#   "python-dotenv",
# ]
# ///

"""
Daily cron job — fills in price_7d_after and price_30d_after for trades
old enough to have those prices available.

Run via: uv run backfill_prices.py
Schedule: once daily, e.g. 6pm ET after market close.
"""

import os
import sys
from datetime import date, datetime, timedelta

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from polygon_utils import get_data_from_polygon

import mysql.connector

_DB_CONFIG = {
    "host":     "YOUR_DB_HOST",
    "port":     3306,
    "database": "marathon",
    "user":     "YOUR_DB_USER",
    "password": "YOUR_DB_PASSWORD",
}


def _get_db():
    return mysql.connector.connect(**_DB_CONFIG)


def _get_price_on_date(ticker: str, target: date) -> float | None:
    """Return the closing price on or just after target date (handles weekends/holidays)."""
    try:
        bars = get_data_from_polygon(
            ticker,
            from_date_=datetime.combine(target, datetime.min.time()),
            multiplier=1,
            timespan="day",
        )
        if bars is not None and not bars.empty:
            return float(bars["close"].iloc[0])
    except Exception as e:
        print(f"  [WARN] Price fetch failed for {ticker} on {target}: {e}")
    return None


def _backfill_window(cursor, cnx, days: int, col: str) -> int:
    cursor.execute(f"""
        SELECT id, ticker, disclosure_date
        FROM test_yash.lawmaker_trades
        WHERE price_at_disclosure IS NOT NULL
          AND {col} IS NULL
          AND disclosure_date <= CURDATE() - INTERVAL {days} DAY
        ORDER BY disclosure_date DESC
        LIMIT 200
    """)
    rows = cursor.fetchall()

    updated = 0
    for row in rows:
        target = row["disclosure_date"] + timedelta(days=days)
        price  = _get_price_on_date(row["ticker"], target)
        if price is not None:
            cursor.execute(
                f"UPDATE test_yash.lawmaker_trades SET {col} = %s WHERE id = %s",
                (price, row["id"]),
            )
            cnx.commit()
            updated += 1
            print(f"  {col}: {row['ticker']} id={row['id']} "
                  f"disclosure={row['disclosure_date']} +{days}d → ${price:.2f}")
        else:
            print(f"  [SKIP] {row['ticker']} id={row['id']} — no price data for {target}")
    return updated


def backfill():
    print(f"Price backfill started — {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n")
    cnx    = _get_db()
    cursor = cnx.cursor(dictionary=True)

    print("── 7-day prices ──")
    n7  = _backfill_window(cursor, cnx, days=7,  col="price_7d_after")

    print("\n── 30-day prices ──")
    n30 = _backfill_window(cursor, cnx, days=30, col="price_30d_after")

    cursor.close()
    cnx.close()
    print(f"\nDone — {n7} 7d prices filled, {n30} 30d prices filled.")


if __name__ == "__main__":
    backfill()
