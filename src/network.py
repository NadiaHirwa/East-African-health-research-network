"""Stage 3, step 4: co-authorship networks and PageRank (Chapter 11).

Input:  data/gold/paper_summary (step 3), data/silver/author_affiliations (step 2)
Output: data/gold/institution_edges/     pairs of matched institutions and how many
                                         papers they wrote together
        data/gold/institution_pagerank/  PageRank of each institution, on all papers and
                                         on East-African-led papers only
        data/gold/country_edges/         pairs of countries (all countries, not only East
                                         Africa) and their joint papers
        data/gold/country_pagerank/      PageRank of each country

The institution network only has the institutions we can match (Stage 2 list plus
the manual list): all in East Africa. Partners abroad appear in the country network.

PageRank is written as in Lab 11: a join and a group-by per round. The networks are
undirected, so each pair is used in both directions, and an edge passes on rank in
proportion to its number of joint papers.

Run from the repository root:
    python src/network.py
"""
import argparse

from pyspark.sql import Window, functions as F

from match import load_institutions
from spark_utils import (GOLD, SILVER, get_spark, pause_for_spark_ui, save_explain, step,
                         write_parquet)

PAPER_SUMMARY = GOLD / "paper_summary"
AUTHOR_AFFILIATIONS = SILVER / "author_affiliations"
INST_EDGES = GOLD / "institution_edges"
INST_PAGERANK = GOLD / "institution_pagerank"
COUNTRY_EDGES = GOLD / "country_edges"
COUNTRY_PAGERANK = GOLD / "country_pagerank"


def edges(members):
    """members: (paper_id, node). Returns (a, b, papers) for every pair with a < b."""
    m = members.distinct()
    pairs = (m.alias("x").join(m.alias("y"), "paper_id")
             .filter(F.col("x.node") < F.col("y.node"))
             .select(F.col("x.node").alias("a"), F.col("y.node").alias("b")))
    return pairs.groupBy("a", "b").agg(F.count("*").alias("papers"))


def pagerank(edge_df, iterations=20, d=0.85):
    """Weighted PageRank on an undirected graph given as (a, b, papers)."""
    both = (edge_df.select(F.col("a").alias("src"), F.col("b").alias("dst"), "papers")
            .unionByName(edge_df.select(F.col("b").alias("src"), F.col("a").alias("dst"), "papers")))
    out_weight = both.groupBy("src").agg(F.sum("papers").alias("out"))
    links = (both.join(out_weight, "src")
             .select("src", "dst", (F.col("papers") / F.col("out")).alias("share")).cache())
    nodes = links.select(F.col("src").alias("node")).distinct().cache()
    n = nodes.count()
    ranks = nodes.withColumn("pr", F.lit(1.0 / n))
    for i in range(iterations):
        contrib = (links.join(ranks.withColumnRenamed("node", "src"), "src")
                   .select(F.col("dst").alias("node"), (F.col("pr") * F.col("share")).alias("c")))
        ranks = (contrib.groupBy("node").agg(F.sum("c").alias("s"))
                 .select("node", ((1 - d) / n + d * F.col("s")).alias("pr")))
        if i % 5 == 4:
            ranks = ranks.localCheckpoint()     # keep the query plan short
    return ranks


def with_rank(ranks, name):
    w = F.rank().over(Window.orderBy(F.desc("pr")))   # small table: one partition is fine
    return ranks.select(F.col("node"), F.col("pr").alias(f"pagerank_{name}"),
                        w.alias(f"rank_{name}"))


def degree(edge_df):
    both = (edge_df.select(F.col("a").alias("node"), "papers")
            .unionByName(edge_df.select(F.col("b").alias("node"), "papers")))
    return both.groupBy("node").agg(F.count("*").alias("partners"),
                                    F.sum("papers").alias("joint_papers"))


def check_with_networkx(edge_df, ranks, top=20):
    """Independent check (as in Lab 11): the same PageRank with NetworkX."""
    import networkx as nx
    g = nx.Graph()
    for r in edge_df.collect():
        g.add_edge(r.a, r.b, weight=r.papers)
    nx_rank = nx.pagerank(g, alpha=0.85, weight="weight")
    nx_top = {k for k, _ in sorted(nx_rank.items(), key=lambda kv: -kv[1])[:top]}
    spark_rows = ranks.collect()
    spark_top = {r.node for r in sorted(spark_rows, key=lambda r: -r.pr)[:top]}
    diff = max(abs(r.pr - nx_rank[r.node]) for r in spark_rows)
    print(f"Check with NetworkX: {len(nx_top & spark_top)} of the top {top} in both; "
          f"largest difference in a PageRank value {diff:.2e}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--iterations", type=int, default=20)
    ap.add_argument("--pause", action="store_true", help="keep Spark open for UI screenshots")
    args = ap.parse_args()
    spark = get_spark("stage3-network")
    spark.sparkContext.setCheckpointDir("/tmp/spark-checkpoints")
    summary = spark.read.parquet(str(PAPER_SUMMARY))
    institutions = load_institutions(spark)

    inst_members = summary.select("paper_id", "ea_led", F.explode("institution_ids").alias("node"))

    with step("institution edges", spark) as s:
        inst_edges = edges(inst_members.select("paper_id", "node"))
        save_explain(inst_edges, "institution_edges")
        write_parquet(inst_edges, INST_EDGES)
        inst_edges = spark.read.parquet(str(INST_EDGES)).cache()
        s["rows"], s["output"] = inst_edges.count(), INST_EDGES

    with step("institution PageRank, all papers", spark) as s:
        pr_all = pagerank(inst_edges, args.iterations).cache()
        s["rows"] = pr_all.count()

    with step("institution PageRank, East-African-led papers", spark) as s:
        led_edges = edges(inst_members.filter("ea_led").select("paper_id", "node")).cache()
        pr_led = pagerank(led_edges, args.iterations).cache()
        s["rows"] = pr_led.count()

    with step("write institution PageRank", spark) as s:
        papers = inst_members.groupBy("node").agg(F.countDistinct("paper_id").alias("papers"))
        table = (institutions.withColumnRenamed("institution_id", "node")
                 .join(papers, "node")
                 .join(degree(inst_edges), "node", "left")
                 .join(with_rank(pr_all, "all"), "node", "left")
                 .join(with_rank(pr_led, "ea_led"), "node", "left")
                 .withColumnRenamed("node", "institution_id")
                 .drop("inst_countries")
                 .orderBy(F.asc_nulls_last("rank_all")))
        write_parquet(table.coalesce(1), INST_PAGERANK)
        s["rows"], s["output"] = table.count(), INST_PAGERANK

    with step("country edges and PageRank", spark) as s:
        aa = spark.read.parquet(str(AUTHOR_AFFILIATIONS))
        country_members = (aa.select("paper_id", F.explode("countries").alias("node"))
                           .unionByName(summary.select("paper_id", F.explode("found_in").alias("node"))))
        c_edges = edges(country_members)
        write_parquet(c_edges, COUNTRY_EDGES)
        c_edges = spark.read.parquet(str(COUNTRY_EDGES)).cache()
        c_pr = pagerank(c_edges, args.iterations)
        c_papers = country_members.distinct().groupBy("node").agg(F.count("*").alias("papers"))
        c_table = (with_rank(c_pr, "all").join(c_papers, "node").join(degree(c_edges), "node")
                   .withColumnRenamed("node", "country").orderBy("rank_all"))
        write_parquet(c_table.coalesce(1), COUNTRY_PAGERANK)
        s["rows"], s["output"] = c_edges.count(), COUNTRY_EDGES

    out = spark.read.parquet(str(INST_PAGERANK))
    print(f"\n{out.count()} institutions with at least one paper; "
          f"{out.filter(F.col('rank_all').isNotNull()).count()} with a co-author link")
    print("Top 15 institutions by PageRank (all papers), with their rank on East-African-led papers:")
    out.select("rank_all", "name", "country", "papers", "partners",
               F.round("pagerank_all", 4).alias("pagerank_all"), "rank_ea_led").show(15, truncate=45)
    print("Top 12 countries by PageRank:")
    (spark.read.parquet(str(COUNTRY_PAGERANK))
     .select("rank_all", "country", "papers", "partners", F.round("pagerank_all", 4).alias("pagerank"))
     .show(12))
    print("Strongest institution links:")
    names = institutions.select("institution_id", "name")
    (inst_edges.join(names.withColumnRenamed("institution_id", "a").withColumnRenamed("name", "name_a"), "a")
     .join(names.withColumnRenamed("institution_id", "b").withColumnRenamed("name", "name_b"), "b")
     .orderBy(F.desc("papers")).select("name_a", "name_b", "papers").show(10, truncate=40))
    check_with_networkx(inst_edges, pr_all)
    pause_for_spark_ui(spark, args.pause)
    spark.stop()


if __name__ == "__main__":
    main()
