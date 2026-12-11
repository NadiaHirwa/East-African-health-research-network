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

## 3. Spark processing (Stage 3 — Silver and Gold)

Run with `python src/stage3.py` (see the main README). Every table is Parquet.

| Step | Script | Output | One row per |
|---|---|---|---|
| Load and deduplicate | `src/papers.py` | `data/silver/papers/` (partitioned by `pub_year`) | paper: title, abstract (HTML removed), year, journal, keywords, funders, `found_in` (country queries that returned it) |
| | | `data/silver/paper_authors/` | author of a paper: position, name, ORCID, affiliations |
| Match affiliations | `src/match.py` | `data/silver/affiliations/` | distinct affiliation text: countries found, institutions matched, `match_type` (`exact`, `words`, `none`) |
| | | `data/silver/author_affiliations/` | author, paper and affiliation, with the above |
| Collaboration | `src/collaboration.py` | `data/gold/paper_summary/` | paper: East African countries, `cross_border`, `other_africa`, `outside_africa`, `ea_led`, institutions |
| | | `data/gold/collaboration_by_year/`, `collaboration_by_country_year/` | year (and country): number of papers and shares, with window-function columns (growth, 3-year average, running total, rank) |
| Networks | `src/network.py` | `data/gold/institution_edges/`, `country_edges/` | pair of institutions (countries) and their joint papers |
| | | `data/gold/institution_pagerank/`, `country_pagerank/` | institution (country): papers, partners, PageRank and rank on all papers and on East-African-led papers |
| TF-IDF | `src/tfidf.py` | `data/gold/tfidf_model/` | the fitted pipeline, to turn a new text into a vector |
| | | `data/gold/paper_tfidf/` | paper: sparse TF-IDF vector of title and abstract, length 1 |

Bronze is read with an explicit schema of only the fields we use, and only `*.json.gz` files are read (a stray unzipped `.json` copy would otherwise be counted twice).

### How affiliations are matched

- **Countries:** country names (and common variants such as *USA*, *UK*, *United Republic of Tanzania*), US state names and codes (*Seattle, WA*), and the main East African cities, listed in `src/countries.py`.
- **Institutions:** each affiliation is cut into parts at commas, semicolons and brackets, normalised the same way as the Stage 2 aliases (checked: Spark and Python give the same result for all 625 variants), then
  1. **exact**: a part equals a name variant;
  2. **words**: all significant words of a variant appear in a part (as a phrase for two-word names). Each variant is joined only on its rarest word, so the join stays small.
- A match counts only when the affiliation's countries agree with the institution's. Acronyms, college names, one-word names and ambiguous names need the institution's country in the text. When an `other name` (former/parent name) collides with another institution's primary `name` (such as *Moi University* or *Kampala International University*), the colliding `other name` is dropped so the institution itself stays unambiguous. A part that still matches two institutions equally well is left unmatched.
- The work is done once per **distinct** affiliation text (309,755) instead of once per author row (781,030), then joined back.
- `data/reference/manual_institutions.csv` adds 24 East African health institutions that are in no Wikipedia list (ministries of health, national hospitals, KEMRI-Wellcome, NIMR Tanzania, APHRC, IDRC, Rwanda Biomedical Centre…), chosen from the commonest unmatched names. Their `source` is `manual` in the outputs.

### Stage 3 summary

Full run on **2026-12-11** with 8 cores and 4 GB of driver memory: **~3.5 minutes** wall-clock (~2.3 minutes of timed Spark steps) for all five steps (timings per step in `data/logs/stage3_timings.csv`).

| Table | Rows | Size on disk |
|---|---:|---:|
| Europe PMC bronze (input) | 69,506 records | 123 MB |
| `papers` | 62,634 | 73 MB |
| `paper_authors` | 656,523 | 40 MB |
| `affiliations` | 309,755 | 22 MB |
| `author_affiliations` | 781,030 | 36 MB |
| `institution_edges` / `country_edges` | 2,608 / 13,115 | < 0.1 MB |
| `paper_tfidf` | 62,597 | 80 MB |

- **Deduplication:** 69,506 records → 62,634 unique papers. Unique papers per country query equal the Stage 1 `hit_count` exactly (Rwanda 5,579, Kenya 27,251, Uganda 20,612, Tanzania 15,478, Burundi 570).
- **Countries:** found for 98.2% of author-affiliation rows. 263,705 rows (33.8%) are in East Africa.
- **Institutions** (East African rows): 58.8% exact, 11.8% words (70.7% total), 29.3% not matched. While building the matcher, random samples of matches were read by eye and the errors found were fixed (a town taken for an institution, two words far apart, primary-name vs former-name collisions such as *Moi University* and *Kampala International University*); `data/logs/stage3_match_sample.csv` holds the hand-checked 60-match sample (59/60 = 98.3% correct).
- **Networks:** 215 institutions have at least one paper, 201 of them a co-author link; the country network has 169 countries. PageRank computed in Spark agrees with NetworkX (same top 20, values within 2.3·10⁻⁵).
- **Collaboration:** 5,891 papers cross East African borders, counted two ways with the same result.
- **TF-IDF:** 62,597 papers (37 with only a very short title and no abstract, such as *Child tears.*, are left out), 50,000 terms of which 32,956 word pairs, 124 terms per paper on average. Sparse vectors take 80 MB; a dense table would take 25 GB.

Limits:
- About 29% of East African affiliations name an institution in neither list (district hospitals, NGOs, small programmes), so institution counts are lower bounds; `data/logs/stage3_unmatched_top.csv` lists the commonest.
- The institution network only contains East African institutions; partners abroad appear in the country network.
- Very large consortium papers connect almost every country, so the country network is dense (99 of 169 countries have 160 or more partner countries); its PageRank mostly follows the number of joint papers.
- An affiliation string that lists several institutions gives all their countries to the author.

---

## Attribution and licensing

- **Europe PMC:** Bibliographic metadata and abstracts retrieved via the EMBL-EBI Europe PMC REST API (https://europepmc.org/RestfulWebService). Users must respect individual article licences for abstracts and full-text metadata.
- **Wikipedia:** Institution pages and lists are licensed under CC BY-SA 4.0 (https://creativecommons.org/licenses/by-sa/4.0/).
