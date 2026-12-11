"""Stage 4: answer the three research questions with tables, charts, and checks.

Questions (from Project 5 brief):
  Q1. How has health research output grown in each country, and how much of it
      crosses East African borders or involves partners outside Africa?
  Q2. Which institutions are at the centre of the network? Does that change if
      you keep only papers led by East African authors?
  Q3. What are the main research topics in each country, and which are growing
      (for example climate and health)?
  Bonus (optional): Who funds East African health research? + top-30 network plot.

Inputs:  Stage 3 Silver/Gold Parquet tables under data/silver/ and data/gold/
Outputs: Summary CSV tables in docs/stage4/
         Publication-ready charts in docs/figures/

Run from the repository root:
    python src/stage4.py
"""
import csv
import math
import re
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import networkx as nx
import numpy as np
from pyspark.ml import PipelineModel
from pyspark.sql import functions as F
from scipy.stats import spearmanr

from spark_utils import EAST_AFRICA, GOLD, ROOT, SILVER, get_spark

OUT_DIR = ROOT / "docs" / "stage4"
FIG_DIR = ROOT / "docs" / "figures"

# Colorblind-safe Okabe-Ito palette for the 5 East African countries
COUNTRY_COLORS = {
    "Kenya": "#0072B2",
    "Uganda": "#E69F00",
    "Tanzania": "#009E73",
    "Rwanda": "#D55E00",
    "Burundi": "#CC79A7",
}

# Curated health research themes for independent topic tracking (title + abstract regex)
HEALTH_THEMES = {
    "HIV / AIDS": r"\b(?:hiv|aids|antiretroviral|human immunodeficiency)\b",
    "Malaria": r"\b(?:malaria|plasmodium|anopheles)\b",
    "Maternal & child health": r"\b(?:maternal|neonatal|pregnan\w+|antenatal|perinatal|child mortality|under-?five|under five|stillbirth)\b",
    "Nutrition & food security": r"\b(?:malnutrition|stunting|wasting|undernutrition|food security|anemia|anaemia|breastfeeding|micronutrient)\b",
    "Tuberculosis": r"\b(?:tuberculosis|mycobacterium tuberculosis|multidrug-resistant tb)\b",
    "NCDs (cancer, CVD, diabetes)": r"\b(?:hypertension|diabetes|cancer|cardiovascular|stroke|non-?communicable)\b",
    "Mental health": r"\b(?:mental health|depression|depressive|anxiety|psychiatric|psychosocial|suicid\w+)\b",
    "Antimicrobial resistance": r"\b(?:antimicrobial resistance|antibiotic resistance|multidrug[- ]resistant|drug[- ]resistant|\bamr\b|carbapenem|beta-?lactamase)\b",
    "Climate & health": r"\b(?:climate change|global warming|extreme weather|heatwave|heat stress|drought|flooding|rainfall variability|climate variability)\b",
    "Digital health & AI": r"\b(?:machine learning|artificial intelligence|deep learning|mhealth|mobile health|telemedicine|digital health|ehealth)\b",
    "COVID-19": r"\b(?:covid-?19|sars-?cov-?2|coronavirus disease 2019)\b",
}

# Geographic words excluded when listing distinctive *topic* terms per country
GEO_STOP = {
    "rwanda", "rwandan", "kigali", "butare", "huye", "kenya", "kenyan", "nairobi", "kilifi",
    "kisumu", "mombasa", "eldoret", "nakuru", "uganda", "ugandan", "kampala", "entebbe",
    "mbarara", "gulu", "rakai", "tanzania", "tanzanian", "dar", "salaam", "dar salaam",
    "moshi", "mwanza", "ifakara", "arusha", "zanzibar", "dodoma", "morogoro", "burundi",
    "burundian", "bujumbura", "east", "africa", "african", "east africa", "east african",
    "sub", "saharan", "sub saharan", "saharan africa", "kcmc", "kemri", "makerere",
    "muhimbili", "knh", "mulago", "kilimanjaro", "victoria", "lake", "lake victoria",
}

# Normalize major funder name variants into canonical agencies (for optional bonus table)
FUNDER_RULES = [
    ("NIH (US National Institutes of Health)",
     r"(?i)\b(?:national institutes? of health|nih|niaid|nichd|nimh|nci|nhlbi|fogarty|niddk|niehs|ninds|nida|"
     r"national institute of allergy|national institute of mental health|national cancer institute|"
     r"national heart, lung|eunice kennedy shriver|national institute of child health|"
     r"national institute of diabetes|national institute of neurological|national institute on drug abuse|"
     r"national institute of environmental health|national eye institute)\b"),
    ("Wellcome Trust", r"(?i)\bwellcome\b"),
    ("Bill & Melinda Gates Foundation", r"(?i)\bgates foundation\b|bill\s*(?:&|and)\s*melinda"),
    ("UK MRC / UKRI / NIHR", r"(?i)\b(?:medical research council|\bmrc\b|ukri|nihr|national institute for health (?:and care )?research|uk research and innovation|bbsrc|esrc|epsrc)\b"),
    ("USAID / PEPFAR / CDC", r"(?i)\b(?:usaid|u\.?s\.? agency for international development|pepfar|centers? for disease control|\bcdc\b)\b"),
    ("EDCTP / European Union", r"(?i)\b(?:edctp|european (?:commission|union|research council)|horizon 2020|horizon europe)\b"),
    ("World Health Organization (WHO)", r"(?i)\b(?:world health organization|\bwho\b)\b"),
    ("DFID / FCDO (UK Aid)", r"(?i)\b(?:dfid|fcdo|foreign, commonwealth|department for international development|uk aid)\b"),
    ("Sida (Sweden)", r"(?i)\b(?:sida|swedish international development)\b"),
    ("DFG / BMBF (Germany)", r"(?i)\b(?:deutsche forschungsgemeinschaft|\bdfg\b|bmbf|german research foundation|german federal ministry)\b"),
    ("Delft / NWO / Dutch Aid", r"(?i)\b(?:nwo|netherlands organisation|dutch ministry)\b"),
    ("IDRC / CIHR (Canada)", r"(?i)\b(?:international development research centre|canadian institutes of health research|\bcihr\b)\b"),
    ("NRF / South Africa", r"(?i)\bnational research foundation\b"),
    ("DELTAS Africa / AAS / SFA", r"(?i)\b(?:deltas africa|african academy of sciences|science for africa)\b"),
]


def setup_style():
    plt.rcParams.update({
        "figure.dpi": 200,
        "savefig.dpi": 200,
        "font.size": 10,
        "axes.titlesize": 12,
        "axes.titleweight": "bold",
        "axes.labelsize": 10,
        "axes.spines.top": False,
        "axes.spines.right": False,
        "axes.grid": True,
        "grid.alpha": 0.25,
        "grid.linestyle": "--",
        "legend.frameon": False,
    })


def write_csv(path, rows, fieldnames=None):
    path.parent.mkdir(parents=True, exist_ok=True)
    if not rows:
        return
    fieldnames = fieldnames or list(rows[0].keys())
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=fieldnames)
        w.writeheader()
        w.writerows(rows)


# --------------------------------------------------------------------------
# Question 1: Output growth and regional / international collaboration
# --------------------------------------------------------------------------

def analyze_q1(spark):
    print("\n=== Q1: Output growth & collaboration ===")
    by_year = [r.asDict() for r in spark.read.parquet(str(GOLD / "collaboration_by_year"))
               .orderBy("pub_year").collect()]
    by_cy = [r.asDict() for r in spark.read.parquet(str(GOLD / "collaboration_by_country_year"))
             .orderBy("country", "pub_year").collect()]
    summary = spark.read.parquet(str(GOLD / "paper_summary"))

    # Country-level totals over the full 2015–2025 period
    per_c = (summary.select("*", F.explode("ea_countries").alias("country"))
             .groupBy("country").agg(
                 F.count("*").alias("total_papers"),
                 F.round(F.avg(F.col("cross_border").cast("int")), 4).alias("cross_border_share"),
                 F.round(F.avg(F.col("other_africa").cast("int")), 4).alias("other_africa_share"),
                 F.round(F.avg(F.col("outside_africa").cast("int")), 4).alias("outside_africa_share"),
                 F.round(F.avg(F.col("ea_led").cast("int")), 4).alias("ea_led_share"),
             ).collect())
    per_c_map = {r["country"]: r.asDict() for r in per_c}

    # Combine with 2015 & 2025 endpoints to compute fold-change and CAGR
    cy_lookup = {(r["country"], r["pub_year"]): r for r in by_cy}
    country_summary = []
    for c in ["Kenya", "Uganda", "Tanzania", "Rwanda", "Burundi"]:
        p15 = cy_lookup[(c, 2015)]["papers"]
        p25 = cy_lookup[(c, 2025)]["papers"]
        cagr = (p25 / p15) ** (1 / 10) - 1
        row = {
            "country": c,
            "papers_2015": p15,
            "papers_2025": p25,
            "fold_change": round(p25 / p15, 2),
            "cagr_pct": round(cagr * 100, 1),
            **{k: v for k, v in per_c_map[c].items() if k != "country"},
        }
        country_summary.append(row)

    # Regional deduplicated totals (independent check: sum of by_year papers == summary.count())
    tot_papers = summary.count()
    assert tot_papers == sum(r["papers"] for r in by_year), "Yearly sum mismatch!"
    reg_stats = summary.agg(
        F.round(F.avg(F.col("cross_border").cast("int")), 4).alias("cross_border_share"),
        F.round(F.avg(F.col("other_africa").cast("int")), 4).alias("other_africa_share"),
        F.round(F.avg(F.col("outside_africa").cast("int")), 4).alias("outside_africa_share"),
        F.round(F.avg(F.col("ea_led").cast("int")), 4).alias("ea_led_share"),
    ).first().asDict()
    p15_all, p25_all = by_year[0]["papers"], by_year[-1]["papers"]
    country_summary.append({
        "country": "East Africa (deduplicated)",
        "papers_2015": p15_all,
        "papers_2025": p25_all,
        "fold_change": round(p25_all / p15_all, 2),
        "cagr_pct": round(((p25_all / p15_all) ** (1 / 10) - 1) * 100, 1),
        "total_papers": tot_papers,
        **reg_stats,
    })

    write_csv(OUT_DIR / "q1_by_year.csv", by_year)
    write_csv(OUT_DIR / "q1_by_country_year.csv", by_cy)
    write_csv(OUT_DIR / "q1_country_summary.csv", country_summary)

    for r in country_summary:
        print(f"  {r['country']:<27} 2015={r['papers_2015']:>4} -> 2025={r['papers_2025']:>4} "
              f"({r['fold_change']:.2f}x, {r['cagr_pct']:>4.1f}%/yr) | total={r['total_papers']:>5} "
              f"| cross-EA={r['cross_border_share']*100:>4.1f}% | outside-AF={r['outside_africa_share']*100:>4.1f}% "
              f"| EA-led={r['ea_led_share']*100:>4.1f}%")

    # Plot Q1: 2-panel figure
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(13.5, 5.2))
    years = [r["pub_year"] for r in by_year]

    # Panel A: Annual papers by country
    for c in ["Kenya", "Uganda", "Tanzania", "Rwanda", "Burundi"]:
        vals = [cy_lookup[(c, y)]["papers"] for y in years]
        fold = vals[-1] / vals[0]
        ax1.plot(years, vals, marker="o", markersize=4.5, linewidth=2.2,
                 color=COUNTRY_COLORS[c], label=f"{c} ({fold:.1f}×)")
        ax1.annotate(f"{c}\n({vals[-1]:,})", xy=(2025, vals[-1]), xytext=(6, 0),
                     textcoords="offset points", va="center", fontsize=8.5,
                     color=COUNTRY_COLORS[c], fontweight="bold")
    ax1.set_title("A. Annual health papers by country (2015–2025)")
    ax1.set_xlabel("Publication year")
    ax1.set_ylabel("Papers (Europe PMC affiliation query)")
    ax1.set_xlim(2014.7, 2026.9)
    ax1.set_xticks(range(2015, 2026, 2))
    ax1.legend(loc="upper left", fontsize=8.5)

    # Panel B: Regional collaboration & leadership shares over time
    series = [
        ("outside_africa_share", "Partners outside Africa", "#0072B2", "-"),
        ("ea_led_share", "East-African first author", "#009E73", "-"),
        ("other_africa_share", "Partners elsewhere in Africa", "#E69F00", "--"),
        ("cross_border_share", "Cross-border East Africa (2+ countries)", "#D55E00", "-"),
    ]
    for col, label, color, ls in series:
        vals = [r[col] * 100 for r in by_year]
        ax2.plot(years, vals, marker="o", markersize=4, linewidth=2.2,
                 linestyle=ls, color=color, label=label)
        ax2.annotate(f"{vals[-1]:.1f}%", xy=(2025, vals[-1]), xytext=(5, 0),
                     textcoords="offset points", va="center", fontsize=8.5,
                     color=color, fontweight="bold")
    ax2.set_title("B. Collaboration & leadership shares (all 62,634 papers)")
    ax2.set_xlabel("Publication year")
    ax2.set_ylabel("Share of East African papers (%)")
    ax2.set_xlim(2014.7, 2026.4)
    ax2.set_ylim(0, 88)
    ax2.set_xticks(range(2015, 2026, 2))
    ax2.legend(loc="center left", bbox_to_anchor=(0.0, 0.45), fontsize=8.5)

    fig.tight_layout()
    fig.savefig(FIG_DIR / "q1_output_and_collaboration.png", bbox_inches="tight")
    plt.close(fig)
    return country_summary


# --------------------------------------------------------------------------
# Question 2: Institutional centrality (All papers vs East-African-led)
# --------------------------------------------------------------------------

def analyze_q2(spark):
    print("\n=== Q2: Institutional centrality & network ===")
    pr_rows = [r.asDict() for r in spark.read.parquet(str(GOLD / "institution_pagerank"))
               .orderBy(F.asc_nulls_last("rank_all")).collect()]
    edge_rows = [r.asDict() for r in spark.read.parquet(str(GOLD / "institution_edges")).collect()]

    # Spearman correlation across all institutions ranked in both graphs
    both = [r for r in pr_rows if r["rank_all"] is not None and r["rank_ea_led"] is not None]
    rho, pval = spearmanr([r["rank_all"] for r in both], [r["rank_ea_led"] for r in both])
    top15_all = {r["institution_id"] for r in pr_rows[:15]}
    top15_led = {r["institution_id"] for r in sorted(both, key=lambda x: x["rank_ea_led"])[:15]}
    print(f"  Institutions in both networks: {len(both)} | Spearman rho = {rho:.4f} (p={pval:.2e})")
    print(f"  Top-15 overlap (all vs EA-led): {len(top15_all & top15_led)}/15")

    top25 = []
    for r in pr_rows[:25]:
        shift = (r["rank_all"] - r["rank_ea_led"]) if (r["rank_all"] and r["rank_ea_led"]) else None
        top25.append({
            "rank_all": r["rank_all"],
            "rank_ea_led": r["rank_ea_led"],
            "rank_shift": shift,
            "institution_id": r["institution_id"],
            "name": r["name"],
            "country": r["country"],
            "kind": r["kind"],
            "source": r["source"],
            "papers": r["papers"],
            "partners": r["partners"],
            "pagerank_all": round(r["pagerank_all"], 5) if r["pagerank_all"] else None,
            "pagerank_ea_led": round(r["pagerank_ea_led"], 5) if r["pagerank_ea_led"] else None,
        })
    write_csv(OUT_DIR / "q2_institution_pagerank_top25.csv", top25)

    for r in top25[:15]:
        sh = f"{r['rank_shift']:+d}" if r["rank_shift"] is not None else "n/a"
        print(f"  #{r['rank_all']:>2} (EA-led #{r['rank_ea_led']:>2}, {sh:>3}) | {r['name'][:44]:<44} "
              f"| {r['country']:<8} | papers={r['papers']:>5} | PR={r['pagerank_all']:.4f}")

    # Plot 1: Dumbbell comparison of Top 20 institutions (All vs EA-led PageRank)
    top20 = top25[:20][::-1]
    fig, ax = plt.subplots(figsize=(10.5, 7.2))
    y = np.arange(len(top20))
    for i, r in enumerate(top20):
        c = COUNTRY_COLORS.get(r["country"], "#666666")
        pr_a, pr_l = r["pagerank_all"], r["pagerank_ea_led"]
        ax.plot([pr_a, pr_l], [i, i], color="#999999", linewidth=1.6, zorder=1)
        ax.scatter(pr_a, i, color=c, s=65, zorder=3,
                   label="All papers" if i == len(top20) - 1 else None)
        ax.scatter(pr_l, i, facecolors="white", edgecolors=c, linewidths=2.0, s=65, zorder=4,
                   label="EA-led papers only" if i == len(top20) - 1 else None)
        shift = r["rank_shift"]
        badge = f" ({shift:+d})" if shift not in (None, 0) else " (=)"
        xmax = max(pr_a, pr_l)
        ax.text(xmax + 0.0012, i, f"#{r['rank_all']}→#{r['rank_ea_led']}{badge}",
                va="center", fontsize=8, color="#333333")

    # Clean display labels for long institution names
    short_names = {
        "uga-makerere-university": "Makerere University",
        "ken-kenya-medical-research-institute": "KEMRI",
        "ken-university-of-nairobi": "University of Nairobi",
        "tan-muhimbili-university-of-health-and-allied-sciences": "MUHAS",
        "rwa-university-of-rwanda": "University of Rwanda",
        "ken-jomo-kenyatta-university-of-agriculture-and-technology": "JKUAT",
        "uga-mbarara-university": "Mbarara University",
        "tan-kcmc-university": "KCMC University",
        "tan-national-institute-for-medical-research": "NIMR (Tanzania)",
        "ken-moi-university": "Moi University",
        "ken-kenyatta-university": "Kenyatta University",
        "tan-kilimanjaro-christian-medical-centre": "KCMC Hospital",
        "uga-mulago-national-referral-hospital": "Mulago Nat. Referral Hosp.",
        "uga-ministry-of-health": "Ministry of Health (Uganda)",
        "ken-aga-khan-university": "Aga Khan University",
        "ken-kenyatta-national-hospital": "Kenyatta Nat. Hospital",
        "tan-ifakara-health-institute": "Ifakara Health Institute",
        "ken-ministry-of-health": "Ministry of Health (Kenya)",
        "tan-muhimbili-national-hospital": "Muhimbili Nat. Hospital",
        "uga-infectious-diseases-research-collaboration": "IDRC (Uganda)",
        "uga-uganda-virus-research-institute": "UVRI",
        "ken-international-livestock-research-institute": "ILRI",
        "ken-international-centre-of-insect-physiology-and-ecology": "icipe",
        "tan-catholic-university-of-health-and-allied-sciences": "CUHAS",
        "tan-kilimanjaro-clinical-research-institute": "KCRI",
        "tan-nelson-mandela-african-institute-of-science-and-technology": "NM-AIST",
        "rwa-rwanda-biomedical-centre": "RBC (Rwanda)",
        "ken-ampath": "AMPATH",
        "tan-university-of-dar-es-salaam": "Univ. of Dar es Salaam",
        "tan-sokoine-university-of-agriculture": "Sokoine Univ. of Agric.",
        "ken-maseno-university": "Maseno University",
        "ken-african-population-and-health-research-center": "APHRC",
        "uga-gulu-university": "Gulu University",
        "uga-busitema-university": "Busitema University",
        "tan-ministry-of-health": "Ministry of Health (Tanzania)",
        "ken-egerton-university": "Egerton University",
        "rwa-ministry-of-health": "Ministry of Health (Rwanda)",
    }

    labels = [f"{short_names.get(r['institution_id'], r['name'][:34])} ({r['country'][:3].upper()})" for r in top20]
    ax.set_yticks(y)
    ax.set_yticklabels(labels, fontsize=8.8)
    ax.set_xlabel("Weighted PageRank score")
    ax.set_title(f"Top 20 East African institutions: All papers vs East-African-led papers\n"
                 f"(Spearman ρ = {rho:.3f} across {len(both)} institutions; filled = all papers, open = EA-led)")
    ax.set_xlim(0, max(r["pagerank_all"] for r in top20) * 1.24)
    # Custom legend for countries + marker fill
    handles = [
        plt.Line2D([0], [0], marker="o", color="w", markerfacecolor="#333333", markersize=7, label="All papers"),
        plt.Line2D([0], [0], marker="o", color="w", markerfacecolor="white", markeredgecolor="#333333",
                   markeredgewidth=1.8, markersize=7, label="EA-led papers"),
    ] + [
        plt.Line2D([0], [0], marker="s", color="w", markerfacecolor=COUNTRY_COLORS[c], markersize=7, label=c)
        for c in ["Uganda", "Kenya", "Tanzania", "Rwanda", "Burundi"]
    ]
    ax.legend(handles=handles, loc="lower right", fontsize=8.5, ncol=2)
    fig.tight_layout()
    fig.savefig(FIG_DIR / "q2_institution_centrality.png", bbox_inches="tight")
    plt.close(fig)

    # Plot 2 (Optional bonus from brief): Network of the 30 most central institutions
    top30 = pr_rows[:30]
    top30_ids = {r["institution_id"] for r in top30}
    meta = {r["institution_id"]: r for r in top30}

    G = nx.Graph()
    for r in top30:
        G.add_node(r["institution_id"], name=r["name"], country=r["country"], pr=r["pagerank_all"])
    for e in edge_rows:
        if e["a"] in top30_ids and e["b"] in top30_ids and e["papers"] >= 15:
            G.add_edge(e["a"], e["b"], weight=e["papers"])

    fig, ax = plt.subplots(figsize=(12.0, 8.8))
    pos = nx.spring_layout(G, k=1.65, weight="weight", seed=42, iterations=150)
    weights = [G[u][v]["weight"] for u, v in G.edges()]
    max_w = max(weights) if weights else 1
    edge_widths = [0.4 + 3.2 * (math.log1p(w) / math.log1p(max_w)) for w in weights]
    edge_alphas = [0.15 + 0.55 * (w / max_w) for w in weights]

    for (u, v), ew, ea in zip(G.edges(), edge_widths, edge_alphas):
        ax.plot([pos[u][0], pos[v][0]], [pos[u][1], pos[v][1]],
                color="#888888", linewidth=ew, alpha=ea, zorder=1)

    node_sizes = [220 + 18000 * meta[n]["pagerank_all"] for n in G.nodes()]
    node_colors = [COUNTRY_COLORS.get(meta[n]["country"], "#666666") for n in G.nodes()]
    nx.draw_networkx_nodes(G, pos, ax=ax, node_size=node_sizes, node_color=node_colors,
                           edgecolors="white", linewidths=1.4, alpha=0.92)

    for n, (x, y_) in pos.items():
        lbl = short_names.get(n, meta[n]["name"][:22])
        dy = -0.065 if n == "uga-uganda-virus-research-institute" else 0.048
        va = "top" if dy < 0 else "bottom"
        ax.text(x, y_ + dy, lbl, fontsize=8.0, ha="center", va=va,
                fontweight="bold" if meta[n]["rank_all"] <= 10 else "normal",
                bbox=dict(boxstyle="round,pad=0.14", fc="white", ec="none", alpha=0.78))

    legend_handles = [
        plt.Line2D([0], [0], marker="o", color="w", markerfacecolor=COUNTRY_COLORS[c],
                   markersize=9, label=c)
        for c in ["Uganda", "Kenya", "Tanzania", "Rwanda", "Burundi"]
    ]
    ax.legend(handles=legend_handles, loc="lower right", title="Country", fontsize=9, frameon=True,
              facecolor="white", edgecolor="#dddddd")
    ax.set_title("Co-authorship network of the 30 most central East African institutions\n"
                 "(node size = PageRank; edges shown for ≥15 joint papers; color = country)")
    ax.axis("off")
    fig.tight_layout()
    fig.savefig(FIG_DIR / "q2_institution_network_top30.png", bbox_inches="tight")
    plt.close(fig)
    return rho, len(both), len(top15_all & top15_led)


# --------------------------------------------------------------------------
# Question 3: Research topics by country & growing topics (2015–2025)
# --------------------------------------------------------------------------

def accumulate_sparse_means(rdd, vocab_size):
    """Sum sparse Spark MLlib vectors by key using partition-level numpy accumulators."""
    def part_acc(iterator):
        sums, counts = {}, {}
        for key, vec in iterator:
            if key not in sums:
                sums[key] = np.zeros(vocab_size, dtype=np.float64)
                counts[key] = 0
            sums[key][vec.indices] += vec.values
            counts[key] += 1
        for k in sums:
            yield (k, (sums[k], counts[k]))

    combined = (rdd.mapPartitions(part_acc)
                .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1]))
                .collect())
    return {k: (s / n, n) for k, (s, n) in combined}


def analyze_q3(spark):
    print("\n=== Q3: Research topics by country & growing topics ===")
    model = PipelineModel.load(str(GOLD / "tfidf_model"))
    vocab = model.stages[4].vocabulary
    vocab_size = len(vocab)

    tfidf = spark.read.parquet(str(GOLD / "paper_tfidf"))
    summary = spark.read.parquet(str(GOLD / "paper_summary")).select("paper_id", "ea_countries")
    papers = spark.read.parquet(str(SILVER / "papers")).select(
        "paper_id", "pub_year",
        F.lower(F.concat_ws(". ", "title", F.coalesce("abstract", F.lit("")))).alias("text")
    )

    # 1. Data-driven TF-IDF means by country and by year
    c_rdd = (tfidf.join(summary, "paper_id")
             .select(F.explode("ea_countries").alias("country"), "features")
             .rdd.map(lambda r: (r["country"], r["features"])))
    country_means = accumulate_sparse_means(c_rdd, vocab_size)

    y_rdd = tfidf.select("pub_year", "features").rdd.map(lambda r: (r["pub_year"], r["features"]))
    year_means = accumulate_sparse_means(y_rdd, vocab_size)

    # Regional average TF-IDF vector across all papers
    total_vec = sum(v * n for v, n in year_means.values())
    total_n = sum(n for _, n in year_means.values())
    reg_mean = total_vec / total_n

    def is_geo(term):
        return term in GEO_STOP or any(w in GEO_STOP for w in term.split())

    # Per-country top general terms + top distinctive terms (lift over regional average)
    country_terms_rows = []
    for c in EAST_AFRICA:
        vec, n = country_means[c]
        # Top overall topic terms (excluding pure geographic names)
        top_idx = np.argsort(-vec)
        top_general = [i for i in top_idx if not is_geo(vocab[i])][:15]
        # Distinctive terms (must have meaningful weight in the country)
        lift = np.where(vec > 0.0015, vec / (reg_mean + 1e-6), 0.0)
        dist_idx = [i for i in np.argsort(-lift) if not is_geo(vocab[i]) and lift[i] > 1.0][:10]
        for rank, i in enumerate(top_general, 1):
            country_terms_rows.append({
                "country": c, "list_type": "top_overall", "rank": rank,
                "term": vocab[i], "mean_tfidf": round(float(vec[i]), 5),
                "lift_vs_region": round(float(vec[i] / (reg_mean[i] + 1e-9)), 2),
            })
        for rank, i in enumerate(dist_idx, 1):
            country_terms_rows.append({
                "country": c, "list_type": "most_distinctive", "rank": rank,
                "term": vocab[i], "mean_tfidf": round(float(vec[i]), 5),
                "lift_vs_region": round(float(vec[i] / (reg_mean[i] + 1e-9)), 2),
            })
        print(f"  {c:<9} top TF-IDF: {', '.join(vocab[i] for i in top_general[:8])}")
        print(f"  {c:<9} distinctive: {', '.join(vocab[i] for i in dist_idx[:6])}")
    write_csv(OUT_DIR / "q3_country_top_terms.csv", country_terms_rows)

    # Data-driven fastest-growing TF-IDF terms: 2015–2017 vs 2023–2025
    early_vec = sum(year_means[y][0] * year_means[y][1] for y in (2015, 2016, 2017)) / sum(
        year_means[y][1] for y in (2015, 2016, 2017))
    late_vec = sum(year_means[y][0] * year_means[y][1] for y in (2023, 2024, 2025)) / sum(
        year_means[y][1] for y in (2023, 2024, 2025))
    # Require meaningful presence in 2023–2025 and non-zero baseline in 2015–2017
    valid = (late_vec >= 0.0012) & (early_vec >= 0.00015)
    growth_ratio = np.divide(late_vec, early_vec, out=np.zeros_like(late_vec), where=valid)
    growing_idx = [i for i in np.argsort(-growth_ratio) if not is_geo(vocab[i]) and growth_ratio[i] > 1.3][:30]
    growing_terms_rows = []
    for rank, i in enumerate(growing_idx, 1):
        growing_terms_rows.append({
            "rank": rank,
            "term": vocab[i],
            "mean_tfidf_2015_2017": round(float(early_vec[i]), 5),
            "mean_tfidf_2023_2025": round(float(late_vec[i]), 5),
            "growth_ratio": round(float(growth_ratio[i]), 2),
        })
    write_csv(OUT_DIR / "q3_growing_terms_tfidf.csv", growing_terms_rows)
    print("  Fastest-growing TF-IDF terms (2015–17 -> 2023–25):",
          ", ".join(f"{r['term']} ({r['growth_ratio']}x)" for r in growing_terms_rows[:10]))

    # 2. Independent two-way verification: curated health themes via regex on title + abstract
    tagged = papers.join(summary, "paper_id")
    theme_cols = {}
    for name, pat in HEALTH_THEMES.items():
        col_name = "t_" + re.sub(r"[^a-z0-9]+", "_", name.lower()).strip("_")
        theme_cols[name] = col_name
        tagged = tagged.withColumn(col_name, F.col("text").rlike(pat).cast("int"))
    tagged = tagged.cache()

    # Themes by year
    agg_exprs = [F.count("*").alias("papers")] + [
        F.sum(c).alias(f"{c}_n") for c in theme_cols.values()
    ] + [
        F.round(F.avg(c) * 100, 2).alias(f"{c}_pct") for c in theme_cols.values()
    ]
    by_year_rows = [r.asDict() for r in tagged.groupBy("pub_year").agg(*agg_exprs).orderBy("pub_year").collect()]

    # Tidy CSV for themes by year
    theme_year_tidy = []
    for r in by_year_rows:
        for name, c in theme_cols.items():
            theme_year_tidy.append({
                "pub_year": r["pub_year"], "theme": name,
                "papers": r[f"{c}_n"], "total_papers": r["papers"],
                "share_pct": r[f"{c}_pct"],
            })
    write_csv(OUT_DIR / "q3_topic_themes_by_year.csv", theme_year_tidy)

    # Themes by country
    by_c_rows = [r.asDict() for r in tagged.select("*", F.explode("ea_countries").alias("country"))
                 .groupBy("country").agg(*agg_exprs).collect()]
    by_c_map = {r["country"]: r for r in by_c_rows}
    theme_country_tidy = []
    for c in ["Kenya", "Uganda", "Tanzania", "Rwanda", "Burundi"]:
        r = by_c_map[c]
        for name, col in theme_cols.items():
            theme_country_tidy.append({
                "country": c, "theme": name,
                "papers": r[f"{col}_n"], "total_papers": r["papers"],
                "share_pct": r[f"{col}_pct"],
            })
    write_csv(OUT_DIR / "q3_topic_themes_by_country.csv", theme_country_tidy)

    # Compute early (2015–2017) vs late (2023–2025) growth for each theme
    theme_growth = []
    for name, col in theme_cols.items():
        if name == "COVID-19":
            continue
        early_n = sum(r[f"{col}_n"] for r in by_year_rows if r["pub_year"] in (2015, 2016, 2017))
        early_tot = sum(r["papers"] for r in by_year_rows if r["pub_year"] in (2015, 2016, 2017))
        late_n = sum(r[f"{col}_n"] for r in by_year_rows if r["pub_year"] in (2023, 2024, 2025))
        late_tot = sum(r["papers"] for r in by_year_rows if r["pub_year"] in (2023, 2024, 2025))
        early_pct = 100 * early_n / early_tot
        late_pct = 100 * late_n / late_tot
        share_ratio = late_pct / early_pct if early_pct > 0 else 0
        count_ratio = late_n / early_n if early_n > 0 else 0
        theme_growth.append({
            "theme": name, "papers_2015_17": early_n, "papers_2023_25": late_n,
            "share_2015_17_pct": round(early_pct, 2), "share_2023_25_pct": round(late_pct, 2),
            "share_ratio": round(share_ratio, 2), "count_fold": round(count_ratio, 2),
        })
    theme_growth.sort(key=lambda x: -x["share_ratio"])
    write_csv(OUT_DIR / "q3_topic_growth_summary.csv", theme_growth)
    print("\n  Theme growth (2015–2017 vs 2023–2025, share of all papers):")
    for g in theme_growth:
        print(f"    {g['theme']:<30} {g['share_2015_17_pct']:>5.2f}% -> {g['share_2023_25_pct']:>5.2f}% "
              f"(share {g['share_ratio']:.2f}x, papers {g['papers_2015_17']:>4} -> {g['papers_2023_25']:>4}, {g['count_fold']:.1f}x)")

    # Plot 1: Heatmap of themes by country
    countries_order = ["Kenya", "Uganda", "Tanzania", "Rwanda", "Burundi"]
    themes_order = [t for t in HEALTH_THEMES if t != "COVID-19"]
    mat = np.array([[by_c_map[c][f"{theme_cols[t]}_pct"] for c in countries_order] for t in themes_order])

    fig, ax = plt.subplots(figsize=(9.5, 6.0))
    im = ax.imshow(mat, cmap="YlGnBu", aspect="auto")
    ax.set_xticks(np.arange(len(countries_order)))
    ax.set_xticklabels(countries_order, fontsize=10, fontweight="bold")
    ax.set_yticks(np.arange(len(themes_order)))
    ax.set_yticklabels(themes_order, fontsize=9.5)
    for i in range(len(themes_order)):
        for j in range(len(countries_order)):
            val = mat[i, j]
            color = "white" if val > mat.max() * 0.58 else "#111111"
            ax.text(j, i, f"{val:.1f}%", ha="center", va="center", color=color, fontsize=9, fontweight="bold")
    cbar = fig.colorbar(im, ax=ax, shrink=0.85, pad=0.02)
    cbar.set_label("Share of country's health papers (%)")
    ax.grid(False)
    ax.set_title("Main health research themes by country (2015–2025)\n(% of each country's papers matching each theme in title or abstract)")
    fig.tight_layout()
    fig.savefig(FIG_DIR / "q3_topics_by_country.png", bbox_inches="tight")
    plt.close(fig)

    # Plot 2: Growing topics (2-panel: trends over time + early vs late share shift)
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(13.8, 5.4))
    years = [r["pub_year"] for r in by_year_rows]
    focus_themes = [
        ("Climate & health", "#009E73", "-"),
        ("Digital health & AI", "#56B4E9", "-"),
        ("Mental health", "#CC79A7", "-"),
        ("Antimicrobial resistance", "#D55E00", "-"),
        ("NCDs (cancer, CVD, diabetes)", "#0072B2", "--"),
    ]
    for name, color, ls in focus_themes:
        col = theme_cols[name]
        vals = [r[f"{col}_pct"] for r in by_year_rows]
        ax1.plot(years, vals, marker="o", markersize=4, linewidth=2.2, linestyle=ls, color=color, label=name)
        ax1.annotate(f"{vals[-1]:.1f}%", xy=(2025, vals[-1]), xytext=(5, 0),
                     textcoords="offset points", va="center", fontsize=8.5, color=color, fontweight="bold")
    ax1.set_title("A. Fast-growing themes (% of all East African papers)")
    ax1.set_xlabel("Publication year")
    ax1.set_ylabel("Share of papers (%)")
    ax1.set_xlim(2014.7, 2026.5)
    ax1.set_xticks(range(2015, 2026, 2))
    ax1.legend(loc="upper left", fontsize=8.5)

    # Panel B: Relative change in share (2023–25 vs 2015–17)
    tg_plot = theme_growth[::-1]
    y_pos = np.arange(len(tg_plot))
    pct_change = [(g["share_ratio"] - 1.0) * 100 for g in tg_plot]
    colors = ["#009E73" if v >= 0 else "#D55E00" for v in pct_change]
    ax2.barh(y_pos, pct_change, color=colors, alpha=0.88)
    ax2.axvline(0, color="#333333", linewidth=1.0)
    for i, (v, g) in enumerate(zip(pct_change, tg_plot)):
        x_text = v + 10 if v >= 0 else 10
        ax2.text(x_text, i, f"{v:+.0f}%  (2023–25: {g['share_2023_25_pct']:.1f}%)",
                 va="center", ha="left", fontsize=8.5, fontweight="bold",
                 color="#00664B" if v >= 0 else "#A84300")
    ax2.set_yticks(y_pos)
    ax2.set_yticklabels([g["theme"] for g in tg_plot], fontsize=9)
    ax2.set_xlabel("Change in paper share: 2023–2025 vs 2015–2017 (%)")
    ax2.set_title("B. Share growth by theme (2023–25 vs 2015–17)")
    xmin, xmax = min(pct_change), max(pct_change)
    ax2.set_xlim(xmin - 25, xmax + 210)

    fig.tight_layout()
    fig.savefig(FIG_DIR / "q3_growing_topics.png", bbox_inches="tight")
    plt.close(fig)
    tagged.unpersist()


# --------------------------------------------------------------------------
# Bonus (optional): Top funders of East African health research
# --------------------------------------------------------------------------

def analyze_funders(spark):
    print("\n=== Bonus: Top funders of East African health research ===")
    papers = spark.read.parquet(str(SILVER / "papers")).select("paper_id", "funders")
    total = papers.count()
    with_funder = papers.filter(F.size("funders") > 0).count()
    print(f"  Papers with at least one funder listed in Europe PMC: {with_funder:,}/{total:,} ({with_funder/total:.1%})")

    # Map raw grant agencies to canonical funders (deduplicating per paper)
    raw = papers.select("paper_id", F.explode("funders").alias("agency"))
    expr = F.lit(None).cast("string")
    for label, pat in reversed(FUNDER_RULES):
        expr = F.when(F.col("agency").rlike(pat), F.lit(label)).otherwise(expr)
    mapped = (raw.withColumn("funder", F.coalesce(expr, F.trim("agency")))
              .filter(F.length("funder") > 1)
              .select("paper_id", "funder").distinct()
              .groupBy("funder").agg(F.count("*").alias("papers"))
              .orderBy(F.desc("papers")).limit(15).collect())

    rows = [{"rank": i, "funder": r["funder"], "papers": r["papers"],
             "share_of_funded_pct": round(100 * r["papers"] / with_funder, 2)}
            for i, r in enumerate(mapped, 1)]
    write_csv(OUT_DIR / "bonus_top_funders.csv", rows)
    for r in rows[:10]:
        print(f"  #{r['rank']:>2} {r['funder']:<42} {r['papers']:>5,} papers ({r['share_of_funded_pct']:.1f}% of funded)")

    top12 = rows[:12][::-1]
    fig, ax = plt.subplots(figsize=(9.5, 5.2))
    y = np.arange(len(top12))
    ax.barh(y, [r["papers"] for r in top12], color="#0072B2", alpha=0.88)
    for i, r in enumerate(top12):
        ax.text(r["papers"] + 80, i, f"{r['papers']:,} ({r['share_of_funded_pct']:.1f}%)",
                va="center", fontsize=8.5, fontweight="bold")
    ax.set_yticks(y)
    ax.set_yticklabels([r["funder"] for r in top12], fontsize=9)
    ax.set_xlabel("Unique East African papers funded (2015–2025)")
    ax.set_title(f"Top funders of East African health research\n"
                 f"(among {with_funder:,} of {total:,} papers [{with_funder/total:.1%}] with grant metadata in Europe PMC)")
    ax.set_xlim(0, max(r["papers"] for r in top12) * 1.24)
    fig.tight_layout()
    fig.savefig(FIG_DIR / "bonus_top_funders.png", bbox_inches="tight")
    plt.close(fig)


def main():
    setup_style()
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    FIG_DIR.mkdir(parents=True, exist_ok=True)
    spark = get_spark("stage4-analysis")
    try:
        analyze_q1(spark)
        analyze_q2(spark)
        analyze_q3(spark)
        analyze_funders(spark)
    finally:
        spark.stop()
    print(f"\nStage 4 complete -> tables in {OUT_DIR}, figures in {FIG_DIR}")


if __name__ == "__main__":
    main()
