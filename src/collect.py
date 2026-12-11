"""Stage 1: collect Europe PMC records, one query per country and year.

Test on one country and year first:
    python src/collect.py --countries Rwanda --years 2015 --max-pages 1
Then run everything (resumes automatically if interrupted):
    python src/collect.py
"""
import argparse
import csv
import gzip
import hashlib
import json
import os
import re
import time
from itertools import islice
from datetime import date, datetime, timezone
from pathlib import Path
from urllib.parse import urlparse
from urllib.robotparser import RobotFileParser

import requests

# Every request names the group and a contact email. The email is read from an
# environment variable so that it is not in the repository:
#     export GROUP_EMAIL="your.name@aims.ac.rw"
GROUP_EMAIL = os.environ.get("GROUP_EMAIL", "").strip()
USER_AGENT = f"AIMS-BDA-2026-A2-group8/1.0 (contact: {GROUP_EMAIL})"

ROOT = Path(__file__).resolve().parent.parent
API = "https://www.ebi.ac.uk/europepmc/webservices/rest/search"
COUNTRIES = ["Rwanda", "Kenya", "Uganda", "Tanzania", "Burundi"]
YEARS = range(2015, 2026)
PAGE_SIZE = 500          # the API allows up to 1000; smaller pages are lighter
BRONZE_DIR = ROOT / "data" / "bronze"
LOG = ROOT / "data" / "logs" / "query_log.csv"

session = requests.Session()
session.headers["User-Agent"] = USER_AGENT
_robots = {}

EMAIL_RE = re.compile(r"(?:mailto:)?[\w.+-]+\s*@\s*[\w-]+(?:\.[\w-]+)+", re.IGNORECASE)


def allowed(url):
    if not GROUP_EMAIL:
        raise SystemExit("Set GROUP_EMAIL first, e.g. export GROUP_EMAIL=\"your.name@aims.ac.rw\": "
                         "every request must carry a contact email in its User-Agent.")
    parts = urlparse(url)
    root = f"{parts.scheme}://{parts.netloc}"
    if root not in _robots:
        parser = RobotFileParser()
        r = session.get(root + "/robots.txt", timeout=30)
        if r.status_code in (401, 403):
            parser.disallow_all = True
        elif r.status_code >= 400:
            parser.allow_all = True
        else:
            parser.parse(r.text.splitlines())
        _robots[root] = parser
    return _robots[root].can_fetch(USER_AGENT, url)


def fetch(url, pause=1.0, retries=4, **kwargs):
    """Polite fetch: robots.txt, our User-Agent, a pause, and retries with backoff."""
    if not allowed(url):
        raise PermissionError(f"robots.txt does not allow {url}")
    for attempt in range(retries):
        try:
            response = session.get(url, timeout=60, **kwargs)
            if response.status_code in (429, 500, 502, 503, 504):
                raise requests.HTTPError(f"status {response.status_code}")
            response.raise_for_status()
            time.sleep(pause)
            return response
        except (requests.RequestException,) as err:
            if attempt == retries - 1:
                raise
            wait = 5 * 2 ** attempt
            print(f"  retry in {wait}s ({err})")
            time.sleep(wait)


def scrub_emails(obj):
    """Remove email addresses from every string, before anything is saved."""
    if isinstance(obj, str):
        return EMAIL_RE.sub("", obj) if "@" in obj else obj
    if isinstance(obj, list):
        return [scrub_emails(x) for x in obj]
    if isinstance(obj, dict):
        return {k: scrub_emails(v) for k, v in obj.items()}
    return obj


def save_raw(source, name, payload, root=BRONZE_DIR):
    folder = Path(root) / f"source={source}" / f"ingest_date={date.today()}"
    folder.mkdir(parents=True, exist_ok=True)
    record = {"collected_at": datetime.now(timezone.utc).isoformat(), "payload": payload}
    path = folder / f"{name}.json.gz"
    with gzip.open(path, "wt", encoding="utf-8") as f:
        json.dump(record, f)
    return path


def done_queries():
    if not LOG.exists():
        return set()
    with open(LOG, newline="") as f:
        return {(r["country"], int(r["year"])) for r in csv.DictReader(f)
                if r["status"] == "complete"}


def log_query(row):
    LOG.parent.mkdir(parents=True, exist_ok=True)
    new = not LOG.exists()
    with open(LOG, "a", newline="") as f:
        w = csv.DictWriter(f, fieldnames=["country", "year", "query", "hit_count",
                                          "records_saved", "pages", "status", "finished_at"])
        if new:
            w.writeheader()
        w.writerow(row)


def iter_pages(query):
    """Yield every page of a query, following the cursor the API returns.

    No page numbers: each response's nextCursorMark is the only thing that
    decides where the next request starts. Stops when the API gives no
    results or returns the same cursor again.
    """
    cursor = "*"
    while True:
        params = {"query": query, "resultType": "core", "format": "json",
                  "pageSize": PAGE_SIZE, "cursorMark": cursor}
        data = fetch(API, params=params).json()
        results = data.get("resultList", {}).get("result", [])
        if not results:
            return
        yield cursor, data
        next_cursor = data.get("nextCursorMark")
        if not next_cursor or next_cursor == cursor:
            return
        cursor = next_cursor


def collect_query(country, year, max_pages=None):
    query = f'AFF:"{country}" AND PUB_YEAR:{year}'
    pages = iter_pages(query)
    if max_pages:                      # testing only
        pages = islice(pages, max_pages)
    saved, hits, n_pages = 0, None, 0
    for cursor, data in pages:
        hits = data["hitCount"]
        tag = hashlib.sha1(cursor.encode()).hexdigest()[:10]   # file name from the cursor
        save_raw("europepmc", f"{country}_{year}_{tag}",
                 scrub_emails({"query": query, "cursorMark": cursor, "response": data}))
        saved += len(data["resultList"]["result"])
        n_pages += 1
        print(f"  {country} {year}: {saved}/{hits}")
    complete = max_pages is None
    log_query({"country": country, "year": year, "query": query, "hit_count": hits,
               "records_saved": saved, "pages": n_pages,
               "status": "complete" if complete else "partial_test",
               "finished_at": datetime.now(timezone.utc).isoformat()})
    if complete and saved != hits:
        print(f"  WARNING: hitCount {hits} but saved {saved}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--countries", nargs="+", default=COUNTRIES)
    ap.add_argument("--years", nargs="+", type=int, default=list(YEARS))
    ap.add_argument("--max-pages", type=int, default=None, help="for testing only")
    args = ap.parse_args()
    finished = done_queries()
    for country in args.countries:
        for year in args.years:
            if (country, year) in finished and not args.max_pages:
                print(f"skip {country} {year} (already complete)")
                continue
            print(f"{country} {year}")
            collect_query(country, year, args.max_pages)


if __name__ == "__main__":
    main()