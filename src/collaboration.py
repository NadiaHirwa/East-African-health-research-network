"""Stage 3, step 3: who each paper involves, and collaboration shares by year.

Input:  data/silver/papers and data/silver/author_affiliations (steps 1 and 2)
Output: data/gold/paper_summary/                 one row per paper: its East African
                                                 countries, partners elsewhere in Africa
                                                 or outside Africa, first author's region
        data/gold/collaboration_by_year/         shares per year, all papers
        data/gold/collaboration_by_country_year/ shares per East African country and year

Definitions (a paper's countries come from all its authors' affiliations, plus the
country query that found it):
- cross_border:   authors in two or more of the five East African countries
- other_africa:   an author in an African country outside the five
- outside_africa: an author outside Africa
- ea_led:         the first author has an East African affiliation

Run from the repository root:
    python src/collaboration.py
"""
import argparse

from pyspark.sql import Window, functions as F

from spark_utils import (EAST_AFRICA, GOLD, SILVER, get_spark, pause_for_spark_ui, save_explain,
                         step, write_parquet)

PAPERS = SILVER / "papers"
AUTHOR_AFFILIATIONS = SILVER / "author_affiliations"
PAPER_SUMMARY = GOLD / "paper_summary"
BY_YEAR = GOLD / "collaboration_by_year"
BY_COUNTRY_YEAR = GOLD / "collaboration_by_country_year"


def paper_summary(papers, aa):
    """One row per paper with the countries and regions it involves."""
    per_paper = aa.groupBy("paper_id").agg(
        F.array_distinct(F.flatten(F.collect_list("ea_countries"))).alias("aff_ea"),
        F.max(F.col("other_africa").cast("int")).cast("boolean").alias("other_africa"),
        F.max(F.col("outside_africa").cast("int")).cast("boolean").alias("outside_africa"),
        F.array_distinct(F.flatten(F.collect_list("institution_ids"))).alias("institution_ids"),
        F.max(F.when((F.col("author_pos") == 1) & (F.size("ea_countries") > 0), 1)
              .otherwise(0)).cast("boolean").alias("ea_led"),
        F.max(F.when(F.col("author_pos") == 1, 1).otherwise(0)).cast("boolean").alias("first_author_has_aff"),
    )
    out = (papers.select("paper_id", "pub_year", "found_in", "n_authors")
           .join(per_paper, "paper_id", "left")
           # The query country is an East African country for sure, even when the
           # affiliation text did not let us find it.
           .withColumn("ea_countries", F.array_sort(F.array_distinct(
               F.concat(F.coalesce("aff_ea", F.array().cast("array<string>")), "found_in"))))
           .withColumn("institution_ids", F.coalesce("institution_ids", F.array().cast("array<string>")))
           .fillna(False, ["other_africa", "outside_africa", "ea_led", "first_author_has_aff"])
           .withColumn("n_ea_countries", F.size("ea_countries"))
           .withColumn("n_institutions", F.size("institution_ids"))
           .withColumn("cross_border", F.col("n_ea_countries") >= 2)
           .drop("aff_ea"))
    return out


def shares(df, group_cols):
    return df.groupBy(*group_cols).agg(
        F.count("*").alias("papers"),
        F.round(F.avg(F.col("cross_border").cast("int")), 4).alias("cross_border_share"),
        F.round(F.avg(F.col("other_africa").cast("int")), 4).alias("other_africa_share"),
        F.round(F.avg(F.col("outside_africa").cast("int")), 4).alias("outside_africa_share"),
        F.round(F.avg(F.col("ea_led").cast("int")), 4).alias("ea_led_share"),
    )


def by_year(summary):
    w = Window.orderBy("pub_year")
    w3 = w.rowsBetween(-2, 0)
    return (shares(summary, ["pub_year"])
            # Window functions: change from the year before and a 3-year moving average.
            .withColumn("papers_growth", F.round(F.col("papers") / F.lag("papers").over(w) - 1, 4))
            .withColumn("cross_border_share_3y", F.round(F.avg("cross_border_share").over(w3), 4))
            .withColumn("outside_africa_share_3y", F.round(F.avg("outside_africa_share").over(w3), 4))
            .orderBy("pub_year"))


def by_country_year(summary):
    per_country = summary.select("*", F.explode("ea_countries").alias("country"))
    w = Window.partitionBy("country").orderBy("pub_year")
    year = Window.partitionBy("pub_year")
    return (shares(per_country, ["country", "pub_year"])
            .withColumn("papers_growth", F.round(F.col("papers") / F.lag("papers").over(w) - 1, 4))
            .withColumn("papers_cumulative", F.sum("papers").over(w.rowsBetween(Window.unboundedPreceding, 0)))
            .withColumn("share_of_year", F.round(F.col("papers") / F.sum("papers").over(year), 4))
            .withColumn("outside_africa_rank", F.rank().over(year.orderBy(F.desc("outside_africa_share"))))
            .orderBy("country", "pub_year"))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--pause", action="store_true", help="keep Spark open for UI screenshots")
    args = ap.parse_args()
    spark = get_spark("stage3-collaboration")
    papers = spark.read.parquet(str(PAPERS))
    aa = spark.read.parquet(str(AUTHOR_AFFILIATIONS))

    with step("paper summary", spark) as s:
        summary = paper_summary(papers, aa)
        save_explain(summary, "paper_summary")
        write_parquet(summary, PAPER_SUMMARY)
        summary = spark.read.parquet(str(PAPER_SUMMARY)).cache()
        s["rows"], s["output"] = summary.count(), PAPER_SUMMARY

    with step("collaboration by year", spark) as s:
        year = by_year(summary)
        write_parquet(year.coalesce(1), BY_YEAR)
        s["rows"], s["output"] = year.count(), BY_YEAR

    with step("collaboration by country and year", spark) as s:
        cy = by_country_year(summary)
        save_explain(cy, "collaboration_by_country_year")
        write_parquet(cy.coalesce(1), BY_COUNTRY_YEAR)
        s["rows"], s["output"] = cy.count(), BY_COUNTRY_YEAR

    print("\nAll papers, by year:")
    spark.read.parquet(str(BY_YEAR)).show(20)
    print("By country, whole period:")
    (shares(summary.select("*", F.explode("ea_countries").alias("country")), ["country"])
     .orderBy(F.desc("papers")).show())

    # Independent check: count cross-border papers a second way, without arrays.
    pc = summary.select("paper_id", F.explode("ea_countries").alias("c"))
    second_way = pc.groupBy("paper_id").agg(F.countDistinct("c").alias("n")).filter("n >= 2").count()
    first_way = summary.filter("cross_border").count()
    print(f"Check: cross-border papers {first_way:,} (array size) vs {second_way:,} (count distinct)")
    print(f"Papers whose first author has no affiliation: "
          f"{summary.filter(~F.col('first_author_has_aff')).count():,} (counted as not East-African-led)")
    assert set(EAST_AFRICA) >= {r.c for r in pc.select("c").distinct().collect()}
    pause_for_spark_ui(spark, args.pause)
    spark.stop()


if __name__ == "__main__":
    main()
