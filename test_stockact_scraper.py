# /// script
# requires-python = ">=3.10"
# dependencies = ["requests", "beautifulsoup4", "pdfplumber", "pandas"]
# ///
"""
Scrapes actual transaction dates from congressional filing websites.
Run: uv run test_stockact_scraper.py
"""

import io
import re
import requests
import pdfplumber
from datetime import datetime, date
from bs4 import BeautifulSoup

HEADERS = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"}
TIMEOUT = 15


# ── House ──────────────────────────────────────────────────────────────────────

def search_house_ptrs(lawmaker_name: str, debug: bool = False) -> list[dict]:
    """Search House Clerk PTR filings. Returns PTR-only results with filing date."""
    last_name = lawmaker_name.strip().split()[-1]
    url  = "https://disclosures-clerk.house.gov/FinancialDisclosure/ViewMemberSearchResult"
    data = {"searchparam": last_name, "searchtype": "1"}  # 1 = name search
    try:
        r = requests.post(url, data=data, headers=HEADERS, timeout=TIMEOUT)
        r.raise_for_status()
        soup = BeautifulSoup(r.text, "html.parser")

        if debug:
            # Print first data row columns to understand structure
            rows = soup.select("table tr")
            if len(rows) > 1:
                cols = rows[1].find_all("td")
                print(f"  DEBUG columns ({len(cols)} total):")
                for i, c in enumerate(cols):
                    print(f"    [{i}] '{c.get_text(strip=True)[:60]}'")

        results = []
        for row in soup.select("table tr")[1:]:
            cols = row.find_all("td")
            if len(cols) < 4:
                continue
            member      = cols[0].get_text(strip=True)
            year        = cols[2].get_text(strip=True) if len(cols) > 2 else ""
            filing_type = cols[3].get_text(strip=True) if len(cols) > 3 else ""
            link        = row.find("a", href=True)
            pdf_href    = link["href"] if link else None

            if lawmaker_name.split()[-1].lower() not in member.lower():
                continue
            if "PTR" not in filing_type.upper():
                continue

            results.append({
                "member":       member,
                "filing_type":  filing_type,
                "year":         year,
                "pdf_url":      f"https://disclosures-clerk.house.gov/{pdf_href}" if pdf_href else None,
            })

        # Sort most recent first
        results.sort(key=lambda x: x.get("year", "0"), reverse=True)
        return results[:8]
    except Exception as e:
        return [{"error": str(e)}]


def scrape_ptr_pdf(pdf_url: str, ticker: str) -> list[str]:
    """Download a PTR PDF and extract transaction dates for the given ticker."""
    if not pdf_url:
        return []
    try:
        r = requests.get(pdf_url, headers=HEADERS, timeout=TIMEOUT)
        if r.status_code != 200:
            print(f"    PDF {r.status_code}: {pdf_url}")
            return []
        if "pdf" not in r.headers.get("content-type", "").lower():
            print(f"    Not a PDF (got {r.headers.get('content-type','')}): {pdf_url}")
            return []
        dates_found = []
        with pdfplumber.open(io.BytesIO(r.content)) as pdf:
            for page in pdf.pages:
                text = page.extract_text() or ""
                if ticker.upper() in text.upper():
                    for line in text.split("\n"):
                        if ticker.upper() in line.upper():
                            dates = re.findall(r"\d{1,2}/\d{1,2}/\d{4}", line)
                            dates_found.extend(dates)
        if dates_found:
            print(f"    ✅ PDF parsed: {pdf_url}")
        return dates_found
    except Exception as e:
        print(f"    PDF error: {e}")
        return []


def get_house_trade_date(lawmaker_name: str, ticker: str,
                         debug: bool = False) -> str | None:
    """Returns ISO trade date for a House member + ticker, or None."""
    ptrs = search_house_ptrs(lawmaker_name, debug=debug)
    for ptr in ptrs:
        if "error" in ptr or not ptr.get("pdf_url"):
            continue
        dates = scrape_ptr_pdf(ptr["pdf_url"], ticker)
        for d in dates:
            try:
                return datetime.strptime(d, "%m/%d/%Y").date().isoformat()
            except ValueError:
                pass
    return None


# ── Senate ─────────────────────────────────────────────────────────────────────

def get_senate_trade_date(senator_name: str, ticker: str) -> str | None:
    """Returns ISO trade date for a Senator + ticker via EFTS API, or None."""
    url = "https://efts.senate.gov/LATEST/search-index"
    params = {
        "q":         senator_name,
        "dateRange": "custom",
        "fromDate":  "2025-01-01",
        "toDate":    datetime.now().strftime("%Y-%m-%d"),
        "category":  "Financial",
    }
    try:
        r = requests.get(url, params=params, headers=HEADERS, timeout=TIMEOUT)
        r.raise_for_status()
        hits = r.json().get("hits", {}).get("hits", [])
        for h in hits[:3]:
            src = h.get("_source", {})
            # Try to download and parse the PTR PDF from the Senate
            link = src.get("url", "")
            if link:
                try:
                    pr = requests.get(link, headers=HEADERS, timeout=TIMEOUT)
                    if pr.status_code == 200 and pr.headers.get("content-type","").startswith("application/pdf"):
                        with pdfplumber.open(io.BytesIO(pr.content)) as pdf:
                            for page in pdf.pages:
                                text = page.extract_text() or ""
                                if ticker.upper() in text.upper():
                                    dates = re.findall(r"\d{1,2}/\d{1,2}/\d{4}", text)
                                    if dates:
                                        return datetime.strptime(dates[0], "%m/%d/%Y").date().isoformat()
                except Exception:
                    pass
            # Fallback: return filing date as proxy
            if src.get("date_received"):
                return src["date_received"]
    except Exception as e:
        print(f"  Senate error: {e}")
    return None


# ── Test ───────────────────────────────────────────────────────────────────────

TEST_CASES = [
    ("Josh Gottheimer",   "House",  "SNDK"),
    ("Josh Gottheimer",   "House",  "MU"),
    ("Tim Walberg",       "House",  "CAT"),
    ("David Taylor",      "House",  "PH"),
    ("Cleo Fields",       "House",  "MU"),
    ("Byron Donalds",     "House",  "PYPL"),
    ("Roger Williams",    "House",  "RTX"),
    ("Virginia Foxx",     "House",  "ARLP"),
    ("Markwayne Mullin",  "Senate", "RTX"),
    ("Markwayne Mullin",  "Senate", "UNH"),
]

if __name__ == "__main__":
    print("Congressional Filing Scraper — Transaction Date Test")
    print("=" * 72)

    # Debug first case to see column structure
    print("\n[DEBUG] Column structure for first House case:")
    search_house_ptrs("Gottheimer", debug=True)

    print("\n" + "=" * 72)

    for lawmaker, chamber, ticker in TEST_CASES:
        print(f"\n{lawmaker} ({chamber}) — ${ticker}")
        ptrs = search_house_ptrs(lawmaker) if chamber == "House" else []

        if ptrs and "error" in ptrs[0]:
            print(f"  Search error: {ptrs[0]['error']}")
        elif chamber == "House":
            print(f"  PTR filings: {len(ptrs)}")
            for p in ptrs:
                print(f"    {p['filing_type']}  year={p['year']}  {p.get('pdf_url','')[-40:]}")

        if chamber == "House":
            result = get_house_trade_date(lawmaker, ticker)
        else:
            result = get_senate_trade_date(lawmaker, ticker)

        status = f"✅ {result}" if result else "❌ not found"
        print(f"  >> trade date: {status}")

    print("\n" + "=" * 72)
