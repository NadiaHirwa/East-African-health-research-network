# East African Health Research Network

**Big Data Analytics with Python — AIMS Rwanda (Assignment 2, Project 5)**

This repository maps health research across five East African countries (**Rwanda, Kenya, Uganda, Tanzania, and Burundi**) from **2015 to 2025** using bibliographic data from the Europe PMC REST API and institutional metadata from Wikipedia. The end goal is to analyse regional and international co-authorship patterns and build a collaborator recommender for new research ideas.

---

## Repository structure

- `src/collect.py` — Stage 1 collector. Queries the Europe PMC REST API by country affiliation and publication year (2015–2025), pages through results with `cursorMark`, removes email addresses from affiliation strings before saving, and stores compressed raw responses in the bronze layer.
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

## Project status

- [x] **Stage 1 — Collect:** Complete. 55/55 Europe PMC queries collected and verified (175 bronze `.json.gz` files, 123 MB compressed, 69,490 country-year hits / 62,634 unique papers).
- [ ] **Stage 2 — Scrape:** Wikipedia lists and institution infoboxes for the five countries.
- [ ] **Stage 3 — Process with Spark:** Deduplication, affiliation matching, co-authorship graph (PageRank), collaboration shares, and TF-IDF.
- [ ] **Stage 4 — Research questions:** Growth, institutional centrality, and research topics.
- [ ] **Stage 5 — Collaborator recommender:** TF-IDF + cosine similarity recommender with evidence papers.

---

## Main findings

*To be added after Stages 3–5 are completed.*

---

## Note on AI tools

AI coding assistants were used to review code, debug edge cases (such as email scrubbing patterns and pagination behavior), and draft documentation. Every script and analysis step is reviewed and understood by the group.
