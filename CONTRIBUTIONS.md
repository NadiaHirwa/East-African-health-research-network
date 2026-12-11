# Group 8 Contributions

**Course:** Big Data Analytics with Python (AIMS Rwanda)  
**Project:** Assignment 2 — Project 5: East African Health Research Network (2015–2025)

Every member contributed to code review, validation, and preparing for the final walkthrough so that anyone in the group can explain every stage of the pipeline. Below is each member's primary stage ownership and concrete deliverables.

---

## Bamwesigye Calvin Kiiza — Stage 1 Lead (Data Collection & Integration)
- Built and ran `src/collect.py` to collect all 55 country-year queries (2015–2025) from the Europe PMC REST API with `cursorMark` pagination, polite rate limiting (`robots.txt`, `User-Agent`, 1-second pause), and pre-save email scrubbing.
- Verified Stage 1 counts against Europe PMC `hitCount`, post-audited bronze files for spaced email strings, and maintained `data/logs/query_log.csv`.
- Set up `.gitignore`, `requirements.txt`, `README.md`, and `data/README.md`, fixed Stage 3 alias-collision and Spark worker portability issues, and ran the final end-to-end verification.

## Nadia Iradukunda — Stage 2 Lead (Wikipedia Scraping & Validation)
- Built and ran `src/scrape.py` to scrape the five East African university list pages, eight research-institute categories, and 201 linked institution pages with BeautifulSoup, caching all raw HTML once in the bronze layer.
- Constructed the institutional reference tables (`data/silver/institutions.csv` and `data/silver/institution_aliases.csv`) with name variants, country/city metadata, and founding-year verification.
- Managed the GitHub repository and pull request merges, and performed the manual precision audit of 60 sampled Stage 3 institution matches (`data/logs/stage3_match_sample.csv`, 59/60 verified).

## Abdulraheem Kahinde — Stage 3 Lead (Spark Processing at Scale)
- Led the modular Apache Spark processing pipeline (`src/stage3.py`, `src/spark_utils.py`, `src/papers.py`, `src/match.py`, `src/collaboration.py`, `src/network.py`, `src/tfidf.py`, and `src/countries.py`).
- Implemented schema-enforced bronze loading, window-based deduplication and collaboration trend metrics, broadcast exact and rarest-word blocked affiliation matching, iterative weighted PageRank with periodic checkpointing (cross-checked against NetworkX), and the 7-stage TF-IDF ML pipeline.
- Tuned Spark execution (`spark.sql.shuffle.partitions=16`), collected runtime and `explain()` query-plan logs (`data/logs/stage3_timings.csv`, `data/logs/explain/`), captured Spark UI evidence (`docs/spark_ui/`), and analysed 100× scaling trade-offs.

## Sarah Ahmed — Stage 4 Lead (Research Questions & Visualisation)
- Led the Stage 4 analysis script (`src/stage4.py`) and executed notebook (`notebooks/stage4_analysis.ipynb`), generating the summary CSV tables in `docs/stage4/` and publication-ready charts in `docs/figures/`.
- Answered the three core research questions: output growth and regional vs. external collaboration (Q1), institutional PageRank centrality on all papers vs. East-African-led papers (Q2), and country topic profiles and fastest-growing health research fields confirmed via unsupervised TF-IDF lift (Q3).
- Built the optional extensions mapping the top-30 institutional co-authorship network and normalizing Europe PMC funding agencies (`grantsList`).

## Brigitte Uwingeneye — Stage 5 Co-Lead (Collaborator Recommender & Spark Core)
- Co-led the Stage 5 collaborator recommender (`src/recommend.py` and `notebooks/stage5_recommender.ipynb`), implementing Spark TF-IDF query vectorization, cosine similarity ranking over all 62,597 normalized paper vectors, and `NEW CONTACT` detection for a chosen home institution.
- Built author disambiguation (ORCID primary keying with unambiguous `(name, institution) -> ORCID` merging and consortium-name filtering) and contributed core Stage 3 Spark modules (`papers.py`, `match.py`, `collaboration.py`, `network.py`, `tfidf.py`) plus the Stage 2 town-article fix.

## Gloria Eboa — Stage 5 Co-Lead (Recommender Evaluation & Report)
- Co-led Stage 5 evaluation and demonstration across three realistic East African health research ideas (`docs/stage5/demo_recommendations.md`, `docs/stage5/demo_recommendations.json`, and `notebooks/stage5_recommender.ipynb`), verifying top-3 supporting papers (PMID/DOI), ORCID coverage, and `NEW CONTACT` usefulness.
- Verified privacy compliance across Stage 5 outputs (confirming zero emails or personal contact details) and led synthesis and writing of the final project report (`report.pdf`), including limitations, ethics, and actionable conclusions.
