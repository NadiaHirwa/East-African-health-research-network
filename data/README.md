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

Completed on **2026-12-10** (20:09–21:06 UTC, ~57 minutes total). All 55 country-year queries finished cleanly and were verified directly against the saved `.json.gz` files (**175 files**, **123 MB** compressed on disk):

| Country | Queries | Pages / Files | API `hitCount` | Records saved | Unique papers | With abstract | With affiliation |
|---|---:|---:|---:|---:|---:|---:|---:|
| Rwanda | 11 | 18 | 5,579 | 5,581 | 5,579 | 90.7% | 99.6% |
| Kenya | 11 | 62 | 27,251 | 27,258 | 27,251 | 92.7% | 99.9% |
| Uganda | 11 | 46 | 20,612 | 20,615 | 20,612 | 93.4% | 99.9% |
| Tanzania | 11 | 38 | 15,478 | 15,482 | 15,478 | 95.1% | 99.8% |
| Burundi | 11 | 11 | 570 | 570 | 570 | 91.8% | 99.3% |
| **Total** | **55** | **175** | **69,490** | **69,506** | **62,634\*** | — | — |

*\*62,634 is the deduplicated count across all five countries combined (the difference from 69,490 comes from papers co-authored across two or more East African countries).*

Two-way verification checks passed:
- Every country's unique paper count matches Europe PMC's `hitCount` exactly (the 16 extra raw rows across all 55 queries are cursor-boundary duplicates).
- The number of bronze `.json.gz` files (175) and total parsed records (69,506) match `data/logs/query_log.csv` exactly.
- A post-collection pass removed 8 remaining spaced email addresses across 4 files so no email addresses remain in the bronze layer.

---

## 2. Wikipedia Institutions (Stage 2)

- **Source:** English Wikipedia, scraped politely with `src/scrape.py` (same `User-Agent` as Stage 1, `robots.txt` checked, one request at a time with a 1-second pause).
- **Starting pages:**
  - `List of universities in <Country>` for the five countries (tables for Kenya, Uganda, Tanzania and Burundi; bullet lists for Rwanda and for Kenya's technical colleges).
  - `Category:Research institutes in <Country>` and its subcategories, one level down (e.g. *Medical research institutes in Uganda*). Burundi has no such category.
  - Kenya's *Proprietary schools* section (private computer and secretarial schools) is skipped: not research institutions.
- **Institution pages:** every article linked from those pages (201), read for city, year founded, type and other names from the infobox, and the bold names in the first paragraph.

### Steps and outputs

| Step | Command | Output | What it holds |
|---|---|---|---|
| lists | `python src/scrape.py --step lists` | `data/silver/wikipedia/institution_links.csv` | One row per list entry: country, name, acronym, article title, parent (for sub-units), location/year/type when the list gives them, section, source page |
| pages | `python src/scrape.py --step pages` | `data/silver/wikipedia/institution_pages.csv` | One row per article: title after redirects, city, year founded, type, other names, lead names, which of the five countries the page mentions |
| reference | `python src/scrape.py --step reference` | `data/silver/institutions.csv` | **Reference table**, one row per institution: `institution_id`, name, country, kind, city, founded, type, Wikipedia link |
| | | `data/silver/institution_aliases.csv` | **Name variants**: `institution_id`, alias, normalised alias, kind (`name`, `list name`, `acronym`, `other name`, `lead name`, `sub-unit`, `sub-unit acronym`), `ambiguous` |

Raw pages are kept in `data/bronze/source=wikipedia/ingest_date=YYYY-MM-DD/<kind>_<title>_<hash>.json.gz`, each with `collected_at` and `payload` (`title`, `url`, `status`, `html`). A 404 is saved too, so it is not asked again.

### How the reference table is built

- Entries are grouped by the article they link to, after redirects. Entries without an article are grouped by country and normalised name (lower case, no accents, punctuation or apostrophes), and join an institution with an article when their name matches one of its names.
- A list link is **not** used when the article does not mention the listing country (three links point to foreign institutions: Limkokwing in Malaysia, IIT Madras and the Indian Institute of Foreign Trade), when it redirects to a list page, or when it is a town's article rather than the institution's (*Eldoret Polytechnic* and *Kitale Technical Institute* link to the towns of Eldoret and Kitale).
- City, year and type come from the infobox; when it has none, from the home country's list.
- The colleges of the University of Rwanda are kept as variants (`sub-unit`) of the university, not as separate institutions.
- A variant shared by two or more institutions (for example `MUST` for Mbarara, Mbeya and Meru, or `Moi University`, a former name of Maseno) is marked `ambiguous = True`: Stage 3 should not match on it alone. Acronyms and generic sub-unit names (such as *College of Education*) should only be used together with the country.

### Stage 2 summary

Scraped on **2026-12-11**: 5 list pages, 8 category pages (one of them, Burundi's, a 404) and 201 institution pages (**214 files**, **6.6 MB** compressed).

| Country | Institutions | With Wikipedia article | City | Year founded | Type |
|---|---:|---:|---:|---:|---:|
| Rwanda | 43 | 11 | 10 | 10 | 33 |
| Kenya | 174 | 64 | 110 | 68 | 81 |
| Uganda | 67 | 65 | 64 | 62 | 55 |
| Tanzania | 55 | 47 | 51 | 49 | 49 |
| Burundi | 23 | 7 | 23 | 23 | 23 |
| **Total** | **362** | **194** | **258** | **212** | **241** |

By kind: 237 universities or colleges, 95 technical colleges, 26 research institutes and 4 nursing schools. The aliases table has **625 name variants**, 24 of them ambiguous.

Independent check: for the 149 institutions whose founding year is given both in the infobox and in the list table, the two agree exactly for 93 and within one year for 104. Several of the larger differences come from one source giving the year a college opened and the other the year it became a university (e.g. University of Nairobi: 1956 vs 1970).

Limits: Wikipedia's lists are incomplete and uneven (Rwanda's list links only 11 articles, and several important health research institutes, such as the Rwanda Biomedical Centre, are in no list or category we read). Stage 3 will report how many affiliations stay unmatched.

---

## Attribution and licensing

- **Europe PMC:** Bibliographic metadata and abstracts retrieved via the EMBL-EBI Europe PMC REST API (https://europepmc.org/RestfulWebService). Users must respect individual article licences for abstracts and full-text metadata.
- **Wikipedia:** Institution pages and lists are licensed under CC BY-SA 4.0 (https://creativecommons.org/licenses/by-sa/4.0/).
