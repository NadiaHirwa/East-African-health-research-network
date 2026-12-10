# Data Guide

Raw and processed datasets are **not** committed to this repository (they are excluded via `.gitignore`). This file documents where the data comes from, how it is organised on disk, and how to reproduce it locally.

---

## 1. Europe PMC (Stage 1 — Bronze)

- **Source:** [Europe PMC REST API](https://www.ebi.ac.uk/europepmc/webservices/rest/search) (EMBL-EBI), free and open with no API key required.
- **Scope:** Five countries (`Rwanda`, `Kenya`, `Uganda`, `Tanzania`, `Burundi`) across 11 publication years (`2015`–`2025`), giving 55 queries in total.
- **Query pattern:**
  ```text
  AFF:"<Country>" AND PUB_YEAR:<Year>
  ```
- **Record detail:** Requested with `resultType=core` and `format=json` so each record includes title, abstract (`abstractText`), journal metadata, authors, and author affiliations.
- **Pagination:** Uses the API's `cursorMark` / `nextCursorMark` mechanism (`pageSize=500`), starting from `*` until the API returns no more results or repeats the cursor.
- **Politeness & privacy:**
  - Checks `robots.txt` before querying and sends an identifying `User-Agent` header with a group contact email (`GROUP_EMAIL`).
  - Sends requests sequentially with a 1-second pause between calls and exponential backoff on transient errors (`429`, `5xx`).
  - Strips email addresses from text fields before writing anything to disk.

### How to reproduce

From the repository root:

```bash
# Optional: set your contact email for the User-Agent header
export GROUP_EMAIL="your.name@aims.ac.rw"

# Quick sanity check (1 country, 1 year, 1 page)
python src/collect.py --countries Rwanda --years 2015 --max-pages 1

# Full collection (resumes automatically if interrupted)
python src/collect.py
```

### Local folder layout

```text
data/
├── bronze/
│   └── source=europepmc/
│       └── ingest_date=YYYY-MM-DD/
│           └── <Country>_<Year>_<cursor_hash>.json.gz
└── logs/
    └── query_log.csv
```

Each `.json.gz` file stores a JSON object with `collected_at` (UTC ISO timestamp) and `payload` (`query`, `cursorMark`, and the raw `response` from Europe PMC). Keeping `ingest_date=YYYY-MM-DD` as a Hive-style folder allows Spark to read the entire directory directly and infer `ingest_date` as a column.

`data/logs/query_log.csv` logs every query with its `hit_count`, `records_saved`, number of pages, completion status, and timestamp. *(Note: Europe PMC occasionally returns 1–2 duplicate records across cursor boundaries, so `records_saved` can slightly exceed `hit_count`; exact deduplication by paper ID is handled in Stage 3.)*

### Collection summary

*To be filled in once the full 55-query run completes.*

---

## 2. Wikipedia Institutions (Stage 2)

*To be added in Stage 2.* Will cover scraped lists of universities and research institutes for Rwanda, Kenya, Uganda, Tanzania, and Burundi, plus infobox fields (city, year founded, public/private type).

---

## Attribution and licensing

- **Europe PMC:** Bibliographic metadata and abstracts retrieved via the EMBL-EBI Europe PMC REST API (https://europepmc.org/RestfulWebService). Users must respect individual article licences for abstracts and full-text metadata.
- **Wikipedia:** Institution pages and lists are licensed under CC BY-SA 4.0 (https://creativecommons.org/licenses/by-sa/4.0/).
