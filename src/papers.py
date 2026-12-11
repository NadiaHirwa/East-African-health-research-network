"""Stage 3, step 1: Europe PMC bronze -> clean Parquet tables, one row per paper.

Reads every saved page in data/bronze/source=europepmc with an explicit schema
(only the fields we use), keeps one row per paper (a paper with Rwandan and
Kenyan authors was found by both queries), and writes:

    data/silver/papers/         one row per paper, partitioned by pub_year
    data/silver/paper_authors/  one row per author of each paper, with their
                                affiliations (emails were removed in Stage 1)

Run from the repository root:
    python src/papers.py
"""
import argparse

from pyspark.sql import Window, functions as F, types as T

from spark_utils import (BRONZE, SILVER, get_spark, pause_for_spark_ui, save_explain,
                         step, write_parquet)

SOURCE = BRONZE / "source=europepmc"
PAPERS = SILVER / "papers"
AUTHORS = SILVER / "paper_authors"

S = T.StringType()
AUTHOR = T.StructType([
    T.StructField("fullName", S),
    T.StructField("firstName", S),
    T.StructField("lastName", S),
    T.StructField("initials", S),
    T.StructField("authorId", T.StructType([T.StructField("type", S), T.StructField("value", S)])),
    T.StructField("authorAffiliationDetailsList", T.StructType([
        T.StructField("authorAffiliation", T.ArrayType(T.StructType([
            T.StructField("affiliation", S)])))])),
])
RECORD = T.StructType([
    T.StructField("id", S),
    T.StructField("source", S),
    T.StructField("pmid", S),
    T.StructField("doi", S),
    T.StructField("title", S),
    T.StructField("abstractText", S),
    T.StructField("pubYear", S),
    T.StructField("firstPublicationDate", S),
    T.StructField("journalInfo", T.StructType([
        T.StructField("journal", T.StructType([T.StructField("title", S)]))])),
    T.StructField("bookOrReportDetails", T.StructType([T.StructField("publisher", S)])),
    T.StructField("pubTypeList", T.StructType([T.StructField("pubType", T.ArrayType(S))])),
    T.StructField("keywordList", T.StructType([T.StructField("keyword", T.ArrayType(S))])),
    T.StructField("grantsList", T.StructType([
        T.StructField("grant", T.ArrayType(T.StructType([T.StructField("agency", S)])))])),
    T.StructField("authorList", T.StructType([T.StructField("author", T.ArrayType(AUTHOR))])),
    T.StructField("citedByCount", T.LongType()),
    T.StructField("isOpenAccess", S),
])
# The file written by save_raw(): {"collected_at": ..., "payload": {"query", "cursorMark", "response"}}
PAGE = T.StructType([
    T.StructField("collected_at", S),
    T.StructField("payload", T.StructType([
        T.StructField("query", S),
        T.StructField("cursorMark", S),
        T.StructField("response", T.StructType([
            T.StructField("hitCount", T.LongType()),
            T.StructField("resultList", T.StructType([
                T.StructField("result", T.ArrayType(RECORD))])),
        ])),
    ])),
])


def read_bronze(spark):
    """One row per (query, record), as saved. Only *.json.gz files are read."""
    pages = (spark.read.schema(PAGE)
             .option("pathGlobFilter", "*.json.gz")
             .json(str(SOURCE)))
    return (pages
            .select("collected_at",
                    F.regexp_extract("payload.query", r'AFF:"([^"]+)"', 1).alias("query_country"),
                    F.explode("payload.response.resultList.result").alias("r"))
            .select("collected_at", "query_country", "r.*"))


def strip_html(col):
    """Abstracts contain tags like <h4>Background</h4>: keep the text only."""
    return F.trim(F.regexp_replace(F.regexp_replace(col, r"<[^>]+>", " "), r"\s+", " "))


def build_papers(records):
    """Deduplicate by paper ID. found_in lists every country query that returned it."""
    records = records.withColumn("paper_id", F.concat_ws(":", "source", "id"))
    found_in = records.groupBy("paper_id").agg(
        F.array_sort(F.collect_set("query_country")).alias("found_in"),
        F.count("*").alias("times_found"))
    # Window function: keep the most recently collected copy of each paper.
    latest = Window.partitionBy("paper_id").orderBy(F.desc("collected_at"))
    one = (records.withColumn("copy", F.row_number().over(latest))
           .filter("copy = 1").drop("copy"))
    return one.join(found_in, "paper_id")


def papers_table(dedup):
    return dedup.select(
        "paper_id", "source", F.col("id").alias("source_id"), "pmid", "doi",
        strip_html("title").alias("title"),
        strip_html("abstractText").alias("abstract"),
        F.col("pubYear").cast("int").alias("pub_year"),
        F.to_date("firstPublicationDate").alias("first_publication_date"),
        F.coalesce("journalInfo.journal.title", "bookOrReportDetails.publisher").alias("journal"),
        F.col("pubTypeList.pubType").alias("pub_types"),
        F.col("keywordList.keyword").alias("keywords"),
        F.array_distinct(F.col("grantsList.grant.agency")).alias("funders"),
        F.coalesce(F.size("authorList.author"), F.lit(0)).alias("n_authors"),
        F.col("citedByCount").alias("cited_by"),
        (F.col("isOpenAccess") == "Y").alias("open_access"),
        "found_in", "times_found",
    ).withColumn("n_authors", F.when(F.col("n_authors") < 0, 0).otherwise(F.col("n_authors")))


def authors_table(dedup):
    """One row per author and paper, in author order (position 1 = first author)."""
    a = dedup.select("paper_id", F.col("pubYear").cast("int").alias("pub_year"),
                     F.posexplode("authorList.author").alias("pos", "a"))
    return a.select(
        "paper_id", "pub_year",
        (F.col("pos") + 1).alias("author_pos"),
        F.col("a.fullName").alias("full_name"),
        F.col("a.firstName").alias("first_name"),
        F.col("a.lastName").alias("last_name"),
        F.col("a.initials").alias("initials"),
        F.when(F.col("a.authorId.type") == "ORCID", F.col("a.authorId.value")).alias("orcid"),
        F.filter(F.col("a.authorAffiliationDetailsList.authorAffiliation.affiliation"),
                 lambda x: F.length(F.trim(x)) > 0).alias("affiliations"),
    )


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--pause", action="store_true", help="keep Spark open for UI screenshots")
    args = ap.parse_args()
    spark = get_spark("stage3-papers")

    with step("read bronze", spark) as s:
        records = read_bronze(spark).cache()
        s["rows"] = records.count()
    raw_rows = s["rows"]

    with step("dedupe papers by ID", spark) as s:
        dedup = build_papers(records).cache()
        save_explain(dedup, "dedupe_papers")
        s["rows"] = dedup.count()

    with step("write papers", spark) as s:
        papers = papers_table(dedup)
        write_parquet(papers, PAPERS, partition_by="pub_year")
        s["rows"], s["output"] = spark.read.parquet(str(PAPERS)).count(), PAPERS

    with step("write paper_authors", spark) as s:
        write_parquet(authors_table(dedup), AUTHORS)
        authors = spark.read.parquet(str(AUTHORS))
        s["rows"], s["output"] = authors.count(), AUTHORS

    # Checks, done a second way: per-country unique papers against the Stage 1 log.
    papers = spark.read.parquet(str(PAPERS))
    print(f"\n{raw_rows:,} records read -> {papers.count():,} unique papers "
          f"({raw_rows - papers.count():,} duplicates removed)")
    print("Unique papers per country query (compare with hit_count in data/logs/query_log.csv):")
    (papers.select(F.explode("found_in").alias("country")).groupBy("country").count()
     .orderBy("country").show())
    with_aff = authors.filter(F.size("affiliations") > 0).count()
    print(f"{authors.count():,} author rows, {with_aff / authors.count():.1%} with an affiliation; "
          f"{papers.filter('n_authors = 0').count():,} papers without an author list")
    pause_for_spark_ui(spark, args.pause)
    spark.stop()


if __name__ == "__main__":
    main()
