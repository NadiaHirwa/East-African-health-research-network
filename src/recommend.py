"""Stage 5: East African health research collaborator recommender.

Given a short description of a research idea, this tool:
  1. Transforms the idea with the Stage 3 TF-IDF pipeline (data/gold/tfidf_model)
     and ranks all 62,597 papers by cosine similarity (dot product on unit vectors).
  2. Ranks regional institutions and regional researchers behind the top matching
     papers, using ORCID (when available) or (normalized name + institution/country)
     to avoid merging different people who share a name.
  3. Shows the 3 most relevant papers as evidence for every suggestion (no contact
     details are ever collected or displayed).
  4. Compares every suggestion against a chosen home institution (default:
     "University of Rwanda") across all 62,634 papers and marks suggestions who
     have never published with it as NEW CONTACT.

Examples (run from the repository root):
    python src/recommend.py "climate change and childhood diarrhoea in East Africa"
    python src/recommend.py "neonatal sepsis antimicrobial resistance" --my-institution "Makerere University" --top 5
    python src/recommend.py --demo
"""
import argparse
import html
import json
import re
import unicodedata
from collections import Counter, defaultdict
from pathlib import Path

from pyspark.ml import PipelineModel
from pyspark.sql import functions as F, types as T

from spark_utils import GOLD, ROOT, SILVER, get_spark

OUT_DIR = ROOT / "docs" / "stage5"

# Group / consortium author names that are not individual researchers
GROUP_AUTHOR_RE = re.compile(
    r"(?i)\b(?:consortium|collaborat\w+|study group|working group|research group|"
    r"network|initiative|committee|project|team|panel|task force|society|association|"
    r"council|ministry|organization|organisation|centre|center|institute|university|"
    r"hospital|programme|program|investigators|authors|for the|on behalf of)\b"
)

DEMO_IDEAS = [
    {
        "id": "idea1_climate_diarrhoea",
        "title": "Climate change and childhood diarrhoea",
        "query": "climate change rainfall temperature and childhood diarrhoea rotavirus waterborne disease in East Africa",
    },
    {
        "id": "idea2_neonatal_amr",
        "title": "Antimicrobial resistance in neonatal sepsis",
        "query": "antimicrobial resistance multidrug resistant bacteria neonatal sepsis bloodstream infection hospital acquired infection",
    },
    {
        "id": "idea3_malaria_vectors",
        "title": "Malaria vector control and insecticide resistance",
        "query": "malaria vector control anopheles mosquito insecticide resistance pyrethroid treated bed nets indoor residual spraying",
    },
]


def clean_title(text):
    if not text:
        return ""
    s = html.unescape(text)
    s = re.sub(r"<[^>]+>", "", s)
    return re.sub(r"\s+", " ", s).strip()


def format_inst_country(inst_name, country):
    if country and inst_name.endswith(f"({country})"):
        return inst_name
    return f"{inst_name} ({country})" if country else inst_name


def norm_name(text):
    if not text:
        return ""
    s = unicodedata.normalize("NFKD", text).encode("ascii", "ignore").decode()
    s = re.sub(r"[^a-z0-9]+", " ", s.lower()).strip()
    return re.sub(r"\s+", " ", s)


def is_person_name(full_name):
    if not full_name or len(full_name.strip()) < 4:
        return False
    if GROUP_AUTHOR_RE.search(full_name):
        return False
    # Require at least two tokens (e.g., surname + given name/initial)
    return len(full_name.strip().split()) >= 2


class CollaboratorRecommender:
    """TF-IDF + cosine similarity collaborator recommender backed by Stage 3 outputs."""

    def __init__(self, spark):
        self.spark = spark
        self.model = PipelineModel.load(str(GOLD / "tfidf_model"))
        self.vectors = spark.read.parquet(str(GOLD / "paper_tfidf")).cache()
        self.papers = (
            spark.read.parquet(str(SILVER / "papers"))
            .select("paper_id", "pub_year", "title", "journal", "pmid", "doi", "cited_by")
            .cache()
        )
        self.summary = (
            spark.read.parquet(str(GOLD / "paper_summary"))
            .select("paper_id", "ea_countries", "institution_ids")
            .cache()
        )
        self.aa = (
            spark.read.parquet(str(SILVER / "author_affiliations"))
            .select("paper_id", "pub_year", "author_pos", "full_name", "last_name",
                    "initials", "orcid", "institution_ids", "ea_countries")
            .cache()
        )
        self.inst_edges = spark.read.parquet(str(GOLD / "institution_edges")).cache()

        # Institution metadata lookup (small: ~215 active institutions)
        pr_rows = spark.read.parquet(str(GOLD / "institution_pagerank")).collect()
        self.inst_meta = {r["institution_id"]: r.asDict() for r in pr_rows}
        self._collab_cache = {}

    def resolve_institution(self, name_or_id):
        """Resolve an institution name or ID (case-insensitive) to its canonical record."""
        if name_or_id in self.inst_meta:
            return self.inst_meta[name_or_id]
        target = norm_name(name_or_id)
        for rec in self.inst_meta.values():
            if norm_name(rec["name"]) == target:
                return rec
        # Substring fallback
        matches = [rec for rec in self.inst_meta.values() if target in norm_name(rec["name"])]
        if len(matches) == 1:
            return matches[0]
        if matches:
            matches.sort(key=lambda r: -r["papers"])
            return matches[0]
        raise ValueError(f"Institution not found in Stage 3 reference table: {name_or_id!r}")

    def _existing_collaborators(self, home_inst_id):
        """Precompute every institution and researcher who has published with home_inst_id."""
        if home_inst_id in self._collab_cache:
            return self._collab_cache[home_inst_id]

        # 1. Partner institutions from institution_edges
        edge_rows = (
            self.inst_edges
            .filter((F.col("a") == home_inst_id) | (F.col("b") == home_inst_id))
            .collect()
        )
        partner_insts = {}
        for r in edge_rows:
            other = r["b"] if r["a"] == home_inst_id else r["a"]
            partner_insts[other] = r["papers"]

        # 2. All papers involving home_inst_id -> all co-authors on those papers
        home_papers = (
            self.summary
            .filter(F.array_contains("institution_ids", home_inst_id))
            .select("paper_id")
        )
        home_paper_count = home_papers.count()

        coauthor_rows = (
            self.aa.join(home_papers, "paper_id")
            .select("paper_id", "full_name", "orcid", "institution_ids", "ea_countries")
            .collect()
        )
        collab_orcids = defaultdict(set)
        collab_name_inst = defaultdict(set)
        collab_name_country = defaultdict(set)
        internal_orcids = set()
        internal_names = set()

        for r in coauthor_rows:
            pid = r["paper_id"]
            nn = norm_name(r["full_name"])
            orc = r["orcid"]
            insts = r["institution_ids"] or []
            countries = r["ea_countries"] or []

            if home_inst_id in insts:
                if orc:
                    internal_orcids.add(orc)
                if nn:
                    internal_names.add(nn)
            if orc:
                collab_orcids[orc].add(pid)
            if nn:
                for iid in insts:
                    collab_name_inst[(nn, iid)].add(pid)
                for c in countries:
                    collab_name_country[(nn, c)].add(pid)

        info = {
            "home_paper_count": home_paper_count,
            "partner_insts": partner_insts,
            "collab_orcids": {k: len(v) for k, v in collab_orcids.items()},
            "collab_name_inst": {k: len(v) for k, v in collab_name_inst.items()},
            "collab_name_country": {k: len(v) for k, v in collab_name_country.items()},
            "internal_orcids": internal_orcids,
            "internal_names": internal_names,
        }
        self._collab_cache[home_inst_id] = info
        return info

    def recommend(self, idea, my_institution="University of Rwanda", top_n=5,
                  top_k_papers=250, min_cosine=0.08, include_internal=False):
        """Return ranked regional institutions and researchers with 3 evidence papers each."""
        home = self.resolve_institution(my_institution)
        home_id = home["institution_id"]
        collab = self._existing_collaborators(home_id)

        # 1. Vectorize the research idea using the Stage 3 Spark TF-IDF pipeline
        q_df = self.spark.createDataFrame([(idea,)], ["text"])
        q_row = self.model.transform(q_df).select("features").first()
        q_vec = q_row["features"]
        if len(q_vec.indices) == 0:
            raise ValueError("Research idea produced an empty TF-IDF vector; try more descriptive health keywords.")

        # 2. Compute cosine similarity against all 62,597 papers (unit vectors -> dot product)
        dot_udf = F.udf(lambda v: float(v.dot(q_vec)), T.DoubleType(), useArrow=False)
        scored = (
            self.vectors
            .withColumn("cosine", dot_udf("features"))
            .filter(F.col("cosine") >= min_cosine)
            .orderBy(F.desc("cosine"))
            .limit(top_k_papers)
        )
        matched_papers = scored.join(self.papers, "paper_id").orderBy(F.desc("cosine")).collect()
        if len(matched_papers) < 20 and min_cosine > 0.04:
            scored = (
                self.vectors
                .withColumn("cosine", dot_udf("features"))
                .filter(F.col("cosine") >= 0.04)
                .orderBy(F.desc("cosine"))
                .limit(top_k_papers)
            )
            matched_papers = scored.join(self.papers, "paper_id").orderBy(F.desc("cosine")).collect()

        paper_map = {r["paper_id"]: r.asDict() for r in matched_papers}
        matched_ids = list(paper_map.keys())
        if not matched_ids:
            return {"idea": idea, "home_institution": home["name"], "institutions": [], "researchers": []}

        # 3. Fetch regional authors & institutions on the top matching papers
        top_df = self.spark.createDataFrame([(pid,) for pid in matched_ids], ["paper_id"])
        aa_rows = (
            self.aa.join(F.broadcast(top_df), "paper_id")
            .filter(F.size("ea_countries") > 0)
            .collect()
        )

        # --- Rank regional institutions ---
        inst_papers = defaultdict(set)
        for r in aa_rows:
            for iid in (r["institution_ids"] or []):
                if iid in self.inst_meta:
                    inst_papers[iid].add(r["paper_id"])

        home_matching_papers = len(inst_papers.get(home_id, set()))
        inst_results = []
        for iid, pids in inst_papers.items():
            if iid == home_id and not include_internal:
                continue
            ranked_pids = sorted(pids, key=lambda p: -paper_map[p]["cosine"])
            score = sum(paper_map[p]["cosine"] for p in ranked_pids)
            max_cos = paper_map[ranked_pids[0]]["cosine"]
            prior_joint = collab["partner_insts"].get(iid, 0)
            meta = self.inst_meta[iid]
            inst_results.append({
                "institution_id": iid,
                "name": meta["name"],
                "country": meta["country"],
                "kind": meta["kind"],
                "score": round(score, 3),
                "matching_papers": len(ranked_pids),
                "max_cosine": round(max_cos, 3),
                "is_new_contact": prior_joint == 0,
                "prior_joint_papers_with_home": prior_joint,
                "evidence_papers": [
                    {
                        "paper_id": p,
                        "pub_year": paper_map[p]["pub_year"],
                        "cosine": round(paper_map[p]["cosine"], 3),
                        "title": clean_title(paper_map[p]["title"]),
                        "journal": paper_map[p]["journal"] or "",
                        "pmid": paper_map[p]["pmid"] or "",
                        "doi": paper_map[p]["doi"] or "",
                    }
                    for p in ranked_pids[:3]
                ],
            })
        inst_results.sort(key=lambda x: (-x["score"], -x["max_cosine"]))

        # --- Rank regional researchers (disambiguated by ORCID or name + institution/country) ---
        # First pass: map (norm_name, primary_inst) -> unique ORCID when unambiguous, so the
        # same person at the same institution is not split across ORCID vs non-ORCID papers.
        name_inst_orcids = defaultdict(set)
        for r in aa_rows:
            full = (r["full_name"] or "").strip()
            if not is_person_name(full) or not r["orcid"]:
                continue
            nn = norm_name(full)
            insts = [i for i in (r["institution_ids"] or []) if i in self.inst_meta]
            if insts:
                name_inst_orcids[(nn, insts[0])].add(r["orcid"])
        unique_orcid_for = {k: next(iter(v)) for k, v in name_inst_orcids.items() if len(v) == 1}
        # An author who also lists an unmatched affiliation (often a hospital) on some
        # papers would otherwise be split into a name+institution and a name+country
        # profile. Give such rows the institution when the name has exactly one matched
        # institution in that country.
        name_country_insts = defaultdict(set)
        for r in aa_rows:
            full = (r["full_name"] or "").strip()
            if not is_person_name(full):
                continue
            insts = [i for i in (r["institution_ids"] or []) if i in self.inst_meta]
            if insts:
                name_country_insts[(norm_name(full), self.inst_meta[insts[0]]["country"])].add(insts[0])

        researcher_papers = defaultdict(set)
        researcher_display = {}
        researcher_insts = defaultdict(Counter)
        researcher_countries = defaultdict(Counter)
        researcher_method = {}
        researcher_raw = {}

        for r in aa_rows:
            full = (r["full_name"] or "").strip()
            if not is_person_name(full):
                continue
            nn = norm_name(full)
            insts = [i for i in (r["institution_ids"] or []) if i in self.inst_meta]
            countries = r["ea_countries"] or []
            primary_inst = insts[0] if insts else None
            primary_country = countries[0] if countries else ""
            if primary_inst is None and not r["orcid"]:
                only = name_country_insts.get((nn, primary_country), set())
                if len(only) == 1:
                    primary_inst = next(iter(only))
                    insts = [primary_inst]
            orc = r["orcid"] or (unique_orcid_for.get((nn, primary_inst)) if primary_inst else None)

            if orc:
                rkey = f"orcid:{orc}"
                method = "ORCID"
            elif primary_inst:
                rkey = f"name_inst:{nn}@{primary_inst}"
                method = "name+institution"
            else:
                rkey = f"name_country:{nn}@{primary_country}"
                method = "name+country"

            researcher_papers[rkey].add(r["paper_id"])
            # Prefer longer display name (e.g., full first name over initials)
            if rkey not in researcher_display or len(full) > len(researcher_display[rkey]):
                researcher_display[rkey] = full
            for iid in insts:
                researcher_insts[rkey][iid] += 1
            for c in countries:
                researcher_countries[rkey][c] += 1
            researcher_method[rkey] = method
            researcher_raw[rkey] = (nn, orc)

        res_results = []
        internal_experts = []
        for rkey, pids in researcher_papers.items():
            nn, orc = researcher_raw[rkey]
            top_inst_id = researcher_insts[rkey].most_common(1)[0][0] if researcher_insts[rkey] else None
            top_country = (
                self.inst_meta[top_inst_id]["country"]
                if top_inst_id
                else (researcher_countries[rkey].most_common(1)[0][0] if researcher_countries[rkey] else "")
            )
            inst_name = self.inst_meta[top_inst_id]["name"] if top_inst_id else f"Unmatched institution ({top_country})"

            is_internal = (
                top_inst_id == home_id
                or (orc and orc in collab["internal_orcids"])
                or (not orc and top_inst_id is None and nn in collab["internal_names"] and top_country == home["country"])
            )

            # Check prior co-authorship with home institution across all 62,634 papers
            prior = 0
            if orc:
                prior = max(
                    collab["collab_orcids"].get(orc, 0),
                    collab["collab_name_inst"].get((nn, top_inst_id), 0) if top_inst_id else 0,
                )
            elif top_inst_id:
                prior = collab["collab_name_inst"].get((nn, top_inst_id), 0)
            else:
                prior = collab["collab_name_country"].get((nn, top_country), 0)

            ranked_pids = sorted(pids, key=lambda p: -paper_map[p]["cosine"])
            score = sum(paper_map[p]["cosine"] for p in ranked_pids)
            max_cos = paper_map[ranked_pids[0]]["cosine"]

            entry = {
                "researcher_key": rkey,
                "name": researcher_display[rkey],
                "institution": inst_name,
                "institution_id": top_inst_id or "",
                "country": top_country,
                "disambiguation": researcher_method[rkey],
                "score": round(score, 3),
                "matching_papers": len(ranked_pids),
                "max_cosine": round(max_cos, 3),
                "is_new_contact": (prior == 0) and (not is_internal),
                "prior_joint_papers_with_home": prior,
                "evidence_papers": [
                    {
                        "paper_id": p,
                        "pub_year": paper_map[p]["pub_year"],
                        "cosine": round(paper_map[p]["cosine"], 3),
                        "title": clean_title(paper_map[p]["title"]),
                        "journal": paper_map[p]["journal"] or "",
                        "pmid": paper_map[p]["pmid"] or "",
                        "doi": paper_map[p]["doi"] or "",
                    }
                    for p in ranked_pids[:3]
                ],
            }
            if is_internal and not include_internal:
                internal_experts.append(entry)
            else:
                res_results.append(entry)

        res_results.sort(key=lambda x: (-x["score"], -x["matching_papers"], -x["max_cosine"]))
        internal_experts.sort(key=lambda x: (-x["score"], -x["matching_papers"]))

        top_papers_preview = [
            {
                "paper_id": r["paper_id"],
                "pub_year": r["pub_year"],
                "cosine": round(r["cosine"], 3),
                "title": clean_title(r["title"]),
                "journal": r["journal"] or "",
            }
            for r in matched_papers[:5]
        ]

        return {
            "idea": idea,
            "home_institution": home["name"],
            "home_institution_id": home_id,
            "home_total_papers": collab["home_paper_count"],
            "home_matching_papers": home_matching_papers,
            "papers_considered": len(matched_papers),
            "top_matching_papers": top_papers_preview,
            "institutions": inst_results[:top_n],
            "researchers": res_results[:top_n],
            "internal_experts_preview": internal_experts[:3],
        }


def format_recommendation(rec):
    """Format a recommendation dictionary as clean readable Markdown/text."""
    lines = [
        f"## Research Idea: \"{rec['idea']}\"",
        f"**Home institution:** {rec['home_institution']} "
        f"({rec['home_total_papers']:,} papers overall; {rec['home_matching_papers']} in the top {rec['papers_considered']} matches)",
        "",
        "### Top Matching Papers (TF-IDF Cosine Similarity)",
    ]
    for i, p in enumerate(rec["top_matching_papers"], 1):
        lines.append(f"{i}. **[{p['cosine']:.3f}]** ({p['pub_year']}) {p['title']} — *{p['journal']}*")

    lines.append("")
    lines.append("### Recommended Regional Institutions")
    for i, inst in enumerate(rec["institutions"], 1):
        tag = "NEW CONTACT" if inst["is_new_contact"] else f"EXISTING COLLABORATOR ({inst['prior_joint_papers_with_home']} prior joint papers)"
        lines.append(
            f"{i}. **{format_inst_country(inst['name'], inst['country'])}** — `{tag}` | "
            f"relevance score `{inst['score']:.3f}` ({inst['matching_papers']} matching papers, max cosine `{inst['max_cosine']:.3f}`)"
        )
        for p in inst["evidence_papers"]:
            ref = f"PMID:{p['pmid']}" if p["pmid"] else (f"DOI:{p['doi']}" if p["doi"] else p["paper_id"])
            lines.append(f"   - [{p['cosine']:.3f}] ({p['pub_year']}) {p['title']} (*{p['journal']}*, {ref})")

    lines.append("")
    lines.append("### Recommended Regional Researchers *(ranked via published work only; no contact details)*")
    for i, res in enumerate(rec["researchers"], 1):
        tag = "NEW CONTACT" if res["is_new_contact"] else f"EXISTING COLLABORATOR ({res['prior_joint_papers_with_home']} prior joint papers)"
        lines.append(
            f"{i}. **{res['name']}** — {format_inst_country(res['institution'], res['country'])} — `{tag}` | "
            f"score `{res['score']:.3f}` ({res['matching_papers']} matching papers; ID: `{res['disambiguation']}`)"
        )
        for p in res["evidence_papers"]:
            ref = f"PMID:{p['pmid']}" if p["pmid"] else (f"DOI:{p['doi']}" if p["doi"] else p["paper_id"])
            lines.append(f"   - [{p['cosine']:.3f}] ({p['pub_year']}) {p['title']} (*{p['journal']}*, {ref})")

    if rec.get("internal_experts_preview"):
        lines.append("")
        lines.append(f"*Internal researchers at {rec['home_institution']} already working on related topics (excluded above):* "
                     + ", ".join(f"{e['name']} ({e['matching_papers']} papers)" for e in rec["internal_experts_preview"]))

    return "\n".join(lines)


def main():
    ap = argparse.ArgumentParser(description="Stage 5: East African health research collaborator recommender")
    ap.add_argument("idea", nargs="?", default=None, help="Short description of a research idea")
    ap.add_argument("--my-institution", default="University of Rwanda",
                    help="Home institution used to flag new contacts (default: University of Rwanda)")
    ap.add_argument("--top", type=int, default=5, help="Number of institutions and researchers to suggest")
    ap.add_argument("--demo", action="store_true",
                    help="Run the 3 demo research ideas and save results under docs/stage5/")
    args = ap.parse_args()

    if not args.demo and not args.idea:
        ap.error("Provide a research idea string, or pass --demo to run the 3 example ideas.")

    spark = get_spark("stage5-recommender")
    try:
        recommender = CollaboratorRecommender(spark)
        if args.demo:
            OUT_DIR.mkdir(parents=True, exist_ok=True)
            all_recs = []
            md_parts = [
                "# Stage 5: Collaborator Recommender — Three Research Ideas",
                f"**Anchor institution for new-contact tagging:** {args.my_institution}",
                "",
            ]
            for item in DEMO_IDEAS:
                print(f"\n=== Running demo idea: {item['title']} ===")
                rec = recommender.recommend(item["query"], my_institution=args.my_institution, top_n=args.top)
                rec["demo_id"] = item["id"]
                rec["demo_title"] = item["title"]
                all_recs.append(rec)
                formatted = format_recommendation(rec)
                print(formatted)
                md_parts.append(formatted)
                md_parts.append("\n---\n")

            (OUT_DIR / "demo_recommendations.json").write_text(
                json.dumps(all_recs, indent=2, ensure_ascii=False), encoding="utf-8"
            )
            (OUT_DIR / "demo_recommendations.md").write_text(
                "\n".join(md_parts), encoding="utf-8"
            )
            print(f"\nSaved demo outputs -> {OUT_DIR / 'demo_recommendations.md'} and .json")
        else:
            rec = recommender.recommend(args.idea, my_institution=args.my_institution, top_n=args.top)
            print(format_recommendation(rec))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
