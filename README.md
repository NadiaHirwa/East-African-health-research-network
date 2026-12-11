# East African Health Research Network

**Big Data Analytics with Python — AIMS Rwanda (Assignment 2, Project 5)**

This repository maps health research across five East African countries (**Rwanda, Kenya, Uganda, Tanzania, and Burundi**) from **2015 to 2025** using bibliographic data from the Europe PMC REST API and institutional metadata from Wikipedia. The end goal is to analyse regional and international co-authorship patterns and build a collaborator recommender for new research ideas.

---

## Repository structure

- `src/collect.py` — Stage 1 collector. Queries the Europe PMC REST API by country affiliation and publication year (2015–2025), pages through results with `cursorMark`, removes email addresses from affiliation strings before saving, and stores compressed raw responses in the bronze layer.
- `src/scrape.py` — Stage 2 scraper. Reads Wikipedia's lists of universities and research-institute categories for the five countries, visits each institution's page for its city, year founded and type (public/private), and builds a reference table of institutions with their name variants. Every page is saved once in the bronze layer and reused on later runs.
- `src/papers.py`, `src/match.py`, `src/collaboration.py`, `src/network.py`, `src/tfidf.py` — Stage 3 Spark jobs (load and deduplicate papers; match affiliations to countries and institutions; collaboration shares by year; co-authorship networks and PageRank; TF-IDF). `src/stage3.py` runs them in order; `src/spark_utils.py` holds the shared Spark session and the timing/`explain()` evidence; `src/countries.py` the country names searched in affiliations.
- `data/reference/manual_institutions.csv` — Short hand-made list of East African health institutions that are in no Wikipedia list (ministries of health, national hospitals, research programmes), used with the Stage 2 table for matching.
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

## Running Stage 3 (Spark processing)

Needs Java 17 or 21 (for Spark), the Stage 1 bronze in `data/bronze/source=europepmc/` and the Stage 2 tables in `data/silver/`. Run from the **repository root**:

```bash
python src/stage3.py                    # all five steps, about 5 minutes on a laptop
python src/stage3.py --from network     # start again from one step
```

Or one step at a time, in this order: `python src/papers.py`, `src/match.py`, `src/collaboration.py`, `src/network.py`, `src/tfidf.py`. Each writes Parquet to `data/silver/` or `data/gold/` and prints its checks. Spark's driver memory is 4 GB; set `SPARK_MEMORY=6g` for more. Add `--pause` to any step to keep Spark running and take screenshots of the Spark UI at http://localhost:4040.

Evidence of scale is written to `data/logs/`: `stage3_timings.csv` (seconds, rows and output size of every step) and `explain/*.txt` (query plans of the heavy steps), with Spark UI screenshots in `docs/spark_ui/`. `stage3_match_sample.csv` lists 60 random matches to check by hand, and `stage3_unmatched_top.csv` the commonest East African names that were not matched.

---

## Project status

- [x] **Stage 1 — Collect:** Complete. 55/55 Europe PMC queries collected and verified (175 bronze `.json.gz` files, 123 MB compressed, 69,490 country-year hits / 62,634 unique papers).
- [x] **Stage 2 — Scrape:** Complete. 5 list pages, 8 category pages and 201 institution pages (214 bronze files, 6.6 MB); reference table of 362 institutions with 625 name variants.
- [x] **Stage 3 — Process with Spark:** Complete. 69,506 records → 62,634 unique papers; 70.7% of East African author affiliations matched to an institution; co-authorship networks of 201 institutions and 169 countries with PageRank; collaboration shares by year; TF-IDF of 62,597 titles and abstracts. Full run ~3.5 minutes on an 8-core laptop.
- [ ] **Stage 4 — Research questions:** Growth, institutional centrality, and research topics.
- [ ] **Stage 5 — Collaborator recommender:** TF-IDF + cosine similarity recommender with evidence papers.

---

## Main findings

*To be added after Stages 3–5 are completed.*

---

## Note on AI tools

AI coding assistants were used to review code, debug edge cases (such as email scrubbing patterns and pagination behavior), and draft documentation. Every script and analysis step is reviewed and understood by the group.
