# East African Health Research Network

**Big Data Analytics with Python — AIMS Rwanda (Assignment 2, Project 5)**

This repository maps health research across five East African countries (**Rwanda, Kenya, Uganda, Tanzania, and Burundi**) from **2015 to 2025** using bibliographic data from the Europe PMC REST API and institutional metadata from Wikipedia. The end goal is to analyse regional and international co-authorship patterns and build a collaborator recommender for new research ideas.

---

## Repository structure

- `src/collect.py` — Stage 1 collector. Queries the Europe PMC REST API by country affiliation and publication year (2015–2025), pages through results with `cursorMark`, removes email addresses from affiliation strings before saving, and stores compressed raw responses in the bronze layer.
- `src/scrape.py` — Stage 2 scraper. Reads Wikipedia's lists of universities and research-institute categories for the five countries, visits each institution's page for its city, year founded and type (public/private), and builds a reference table of institutions with their name variants. Every page is saved once in the bronze layer and reused on later runs.
- `data/logs/query_log.csv` — Audit log recording hit counts, saved records, page counts, and completion status for all 55 country-year queries.
- `data/README.md` — Details on data sources, licensing, folder layout, Stage 1 collection summary, and how to reproduce the downloads. (Raw data files are kept out of Git.)
- `requirements.txt` — Pinned Python dependencies.
- `notebooks/` — Exploratory and analysis notebooks (to be added in later stages).
- `CONTRIBUTIONS.md` — Breakdown of who worked on each stage.

---

## Setup

Python 3.10+ is recommended. Install dependencies:

```bash
pip install -r requirements.txt
```

Set your contact email in the environment so the collector identifies the group in its `User-Agent` header:

```bash
export GROUP_EMAIL="your.name@aims.ac.rw"
```

---

## Running Stage 1 (Data Collection)

Always run commands from the **repository root**.

Test on a single country and year first (1 page):

```bash
python src/collect.py --countries Rwanda --years 2015 --max-pages 1
```

Run the full collection (5 countries × 11 years = 55 queries). If interrupted, running the same command again resumes automatically using `data/logs/query_log.csv`:

```bash
python src/collect.py
```

---

## Running Stage 2 (Wikipedia scrape)

Run from the **repository root**. The scraper uses the same `User-Agent` and `GROUP_EMAIL` as Stage 1, checks `robots.txt`, and waits one second between requests. Pages already saved in `data/bronze/source=wikipedia/` are read from disk and never fetched again.

Test step by step (the second command visits only 20 institution pages):

```bash
python src/scrape.py --step lists
python src/scrape.py --step pages --max-pages 20
```

Run everything (about 6 minutes the first time, a few seconds afterwards):

```bash
python src/scrape.py
```

The three steps are `lists` → `pages` → `reference`; each reads the previous step's output, so run them in that order. The result is `data/silver/institutions.csv` (one row per institution) and `data/silver/institution_aliases.csv` (its name variants), which Stage 3 uses to match affiliations.

---

## Project status

- [x] **Stage 1 — Collect:** Complete. 55/55 Europe PMC queries collected and verified (175 bronze `.json.gz` files, 123 MB compressed, 69,490 country-year hits / 62,634 unique papers).
- [x] **Stage 2 — Scrape:** Complete. 5 list pages, 7 category pages and 201 institution pages (214 bronze files, 6.6 MB); reference table of 362 institutions with 627 name variants.
- [ ] **Stage 3 — Process with Spark:** Deduplication, affiliation matching, co-authorship graph (PageRank), collaboration shares, and TF-IDF.
- [ ] **Stage 4 — Research questions:** Growth, institutional centrality, and research topics.
- [ ] **Stage 5 — Collaborator recommender:** TF-IDF + cosine similarity recommender with evidence papers.

---

## Main findings

*To be added after Stages 3–5 are completed.*

---

## Note on AI tools

AI coding assistants were used to review code, debug edge cases (such as email scrubbing patterns and pagination behavior), and draft documentation. Every script and analysis step is reviewed and understood by the group.
