"""Stage 3, step 2: match affiliation text to countries and to our reference institutions.

Input:  data/silver/paper_authors (step 1); from Stage 2, data/silver/institutions.csv
        and data/silver/institution_aliases.csv; and data/reference/manual_institutions.csv,
        a short hand-made list of East African health institutions that are in no
        Wikipedia list (ministries, national hospitals, research programmes)
Output: data/silver/affiliations/         one row per distinct affiliation text:
                                          countries found, institutions matched, how
        data/silver/author_affiliations/  one row per author, paper and affiliation

How an affiliation is matched (work is done once per distinct text, then joined back):
1. Countries: every country name, US state, or main East African city in the text.
2. The text is cut into parts at commas, semicolons and brackets, and each part is
   normalised the same way as the Stage 2 aliases (lower case, no accents/punctuation).
3. Exact: a part equals a name variant of an institution.
4. Words: for parts with no exact match, all significant words of a variant appear in
   the part (as a phrase, for variants of two words). To keep this join small, each
   variant is joined only on its rarest word (blocking), then checked in full.
5. A match is kept only if the affiliation's countries agree with the institution's
   (or no country is found). Acronyms, college names and ambiguous variants need the
   institution's country in the text. If a part still matches two institutions
   equally well, it is left unmatched.

Run from the repository root:
    python src/match.py
"""
import argparse
import csv
import re

from pyspark.sql import Window, functions as F

from countries import AFRICA, US_STATE_CODES, variant_map
from spark_utils import (DATA, EAST_AFRICA, LOGS, SILVER, get_spark, pause_for_spark_ui,
                         save_explain, step, write_parquet)

AUTHORS = SILVER / "paper_authors"
INSTITUTIONS_CSV = SILVER / "institutions.csv"
ALIASES_CSV = SILVER / "institution_aliases.csv"
MANUAL_CSV = DATA / "reference" / "manual_institutions.csv"
AFFILIATIONS = SILVER / "affiliations"
AUTHOR_AFFILIATIONS = SILVER / "author_affiliations"

ACCENTED = "àáâäãåāçćčèéêëēěìíîïīñńòóôöõøōùúûüūýÿšžł"
PLAIN = "aaaaaaaccceeeeeeiiiiinnooooooouuuuuyyszl"
STOP_WORDS = {"of", "the", "and", "for", "in", "at", "de", "du", "des", "la", "le", "et", "d", "l"}
# Variants that need the institution's country in the text to count.
STRICT_KINDS = ["acronym", "sub-unit", "sub-unit acronym", "manual country alias"]


def normalize_col(col):
    """Spark version of normalize() in scrape.py: the two must give the same result."""
    c = F.lower(col)
    c = F.regexp_replace(c, r"['’`.]", "")
    c = F.translate(c, ACCENTED, PLAIN)
    c = F.regexp_replace(c, "&", " and ")
    c = F.regexp_replace(c, r"[^a-z0-9]+", " ")
    c = F.trim(c)
    c = F.regexp_replace(c, r"^the ", "")
    return F.trim(F.regexp_replace(c, r"\s+", " "))


def country_col(text):
    """Array of the countries an affiliation mentions."""
    variants = variant_map()
    pattern = r"\b(" + "|".join(re.escape(v) for v in sorted(variants, key=len, reverse=True)) + r")\b"
    lookup = F.create_map(*[F.lit(x) for kv in variants.items() for x in kv])
    found = F.transform(F.regexp_extract_all(normalize_col(text), F.lit(pattern), 1),
                        lambda v: F.element_at(lookup, v))
    us_state = F.regexp_extract(text, r",\s*(" + "|".join(US_STATE_CODES)
                                + r")\.?\s*(\d{5}(-\d{4})?)?\s*\.?\s*$", 1) != ""
    found = F.when(us_state, F.array_union(found, F.array(F.lit("United States")))).otherwise(found)
    return F.array_sort(F.array_distinct(F.filter(found, lambda c: c.isNotNull())))


def split_bar(col):
    return F.filter(F.split(F.coalesce(col, F.lit("")), r"\s*\|\s*"), lambda x: x != "")


def load_institutions(spark):
    """Stage 2's institutions plus the new ones from the manual list (source column says which)."""
    wiki = (spark.read.csv(str(INSTITUTIONS_CSV), header=True)
            .select("institution_id", "name", "country", "kind", "city", "type",
                    F.array_union(F.array("country"), split_bar(F.col("also_listed_in")))
                    .alias("inst_countries"), F.lit("wikipedia").alias("source")))
    manual = (spark.read.csv(str(MANUAL_CSV), header=True)
              .filter(F.col("name").isNotNull())
              .join(wiki.select("institution_id"), "institution_id", "left_anti")
              .select("institution_id", "name", "country", "kind", "city", "type",
                      F.array("country").alias("inst_countries"), F.lit("manual").alias("source")))
    return wiki.unionByName(manual)


def load_aliases(spark, institutions):
    """All name variants with what matching needs: country, strictness, significant words."""
    wiki = spark.read.csv(str(ALIASES_CSV), header=True).select("institution_id", "alias", "kind")
    manual = spark.read.csv(str(MANUAL_CSV), header=True)
    manual = (manual.select("institution_id", F.explode(split_bar(F.col("aliases"))).alias("alias"),
                            F.lit("manual name").alias("kind"))
              .unionByName(manual.select("institution_id",
                                         F.explode(split_bar(F.col("country_aliases"))).alias("alias"),
                                         F.lit("manual country alias").alias("kind"))))
    aliases = (wiki.unionByName(manual)
               .withColumn("alias_norm", normalize_col(F.col("alias")))
               .filter(F.length("alias_norm") >= 2)
               .dropDuplicates(["institution_id", "alias_norm"]))
    # If an "other name" (e.g. a former parent university) is another institution's
    # primary name ("Moi University", "Kampala International University"), drop that
    # colliding "other name" so the institution itself stays unambiguous.
    primary_owners = (aliases.filter(F.col("kind") == "name")
                      .groupBy("alias_norm")
                      .agg(F.collect_set("institution_id").alias("name_owners")))
    aliases = (aliases.join(primary_owners, "alias_norm", "left")
               .filter(~((F.col("kind") == "other name")
                         & F.col("name_owners").isNotNull()
                         & ~F.array_contains("name_owners", F.col("institution_id"))))
               .drop("name_owners"))
    # A variant shared by two or more institutions is ambiguous.
    owners = aliases.groupBy("alias_norm").agg(F.countDistinct("institution_id").alias("n_owners"))
    words = F.filter(F.split("alias_norm", " "), lambda w: ~w.isin(*STOP_WORDS))
    return (aliases.join(owners, "alias_norm")
            .join(institutions.select("institution_id", F.col("country").alias("inst_country"),
                                      "inst_countries"), "institution_id")
            .withColumn("ambiguous", F.col("n_owners") > 1)
            .withColumn("alias_words", F.array_distinct(words))
            # one-word names ('Kitale') could be a town: they need the country too
            .withColumn("strict", F.col("ambiguous") | F.col("kind").isin(*STRICT_KINDS)
                        | (F.size("alias_words") < 2))
            .drop("n_owners"))


def affiliation_parts(authors):
    """Distinct affiliation texts, and their parts (cut at , ; ( ) ), normalised."""
    affs = (authors.select(F.explode("affiliations").alias("affiliation")).distinct()
            .withColumn("aff_id", F.sha2("affiliation", 256).substr(1, 16))
            .withColumn("countries", country_col(F.col("affiliation"))))
    parts = (affs.select("aff_id", "countries",
                         F.explode(F.split("affiliation", r"[,;()]")).alias("part"))
             # drop footnote marks at the start: "9 University of Nairobi", "b MedMetrics"
             .withColumn("part", F.regexp_replace("part", r"^\s*(\d+|[a-z]|[*†‡§‖¶#]+)\s+(?=[A-Z])", ""))
             .withColumn("part_norm", normalize_col(F.col("part")))
             .filter(F.length("part_norm") >= 2)
             .select("aff_id", "countries", "part_norm").distinct())
    return affs, parts


def country_ok(df):
    """The affiliation's countries agree with the institution's (see the module docstring)."""
    overlap = F.size(F.array_intersect("countries", "inst_countries")) > 0
    no_country = F.size("countries") == 0
    return df.filter(F.when(F.col("strict"), overlap).otherwise(overlap | no_country))


def best_per_part(candidates, score_cols):
    """Keep the best-scoring institution per part; drop parts where two institutions tie."""
    w = Window.partitionBy("aff_id", "part_norm").orderBy(*[F.desc(c) for c in score_cols])
    ranked = candidates.withColumn("r", F.dense_rank().over(w)).filter("r = 1")
    n = Window.partitionBy("aff_id", "part_norm")
    return (ranked.withColumn("n_inst", F.size(F.collect_set("institution_id").over(n)))
            .filter("n_inst = 1").drop("r", "n_inst"))


def match_exact(parts, aliases):
    cand = parts.join(F.broadcast(aliases), parts.part_norm == aliases.alias_norm)
    cand = country_ok(cand).withColumn("strict_score", (~F.col("strict")).cast("int"))
    return best_per_part(cand, ["strict_score"]).select(
        "aff_id", "part_norm", "institution_id", F.lit("exact").alias("match_type"))


def match_words(parts, aliases):
    """Word-based match with blocking on each variant's rarest word."""
    eligible = aliases.filter(~F.col("strict") & (F.size("alias_words") >= 2))
    part_words = parts.withColumn("words", F.array_distinct(F.split("part_norm", " ")))
    # How many distinct parts contain each word: the rarest word of a variant is its key.
    df = (part_words.select("part_norm", F.explode("words").alias("word")).distinct()
          .groupBy("word").agg(F.count("*").alias("df")))
    keys = (eligible.select("alias_norm", "institution_id", F.explode("alias_words").alias("word"))
            .join(df, "word", "left").fillna(0, ["df"])
            .withColumn("r", F.row_number().over(
                Window.partitionBy("alias_norm", "institution_id").orderBy("df", "word")))
            .filter("r = 1").select("alias_norm", "institution_id", F.col("word").alias("key")))
    eligible = eligible.join(keys, ["alias_norm", "institution_id"])
    exploded = part_words.select("aff_id", "countries", "part_norm", "words",
                                 F.explode("words").alias("key"))
    cand = (exploded.join(F.broadcast(eligible), "key")
            .filter(F.size(F.array_except("alias_words", "words")) == 0))
    cand = country_ok(cand).withColumn(
        "phrase", F.instr(F.concat(F.lit(" "), "part_norm", F.lit(" ")),
                          F.concat(F.lit(" "), "alias_norm", F.lit(" "))) > 0
    ).withColumn("phrase", F.col("phrase").cast("int")).withColumn("n_words", F.size("alias_words"))
    # Two words apart are too weak: 'University of Kigali' is not 'University Teaching
    # Hospital of Kigali'. Short names must appear as a phrase.
    cand = cand.filter((F.col("phrase") == 1) | (F.col("n_words") >= 3))
    return best_per_part(cand, ["phrase", "n_words"]).select(
        "aff_id", "part_norm", "institution_id", F.lit("words").alias("match_type"))


def regions(countries):
    africa = list(AFRICA)
    return {
        "ea_countries": F.array_sort(F.array_intersect(countries, F.array(*[F.lit(c) for c in EAST_AFRICA]))),
        "other_africa": F.exists(countries, lambda c: c.isin(*africa) & ~c.isin(*EAST_AFRICA)),
        "outside_africa": F.exists(countries, lambda c: ~c.isin(*africa)),
    }


def check_normalize(spark):
    """Independent check: Spark's normalize_col gives the same as Python's normalize()."""
    aliases = spark.read.csv(str(ALIASES_CSV), header=True)
    bad = aliases.filter(normalize_col(F.col("alias")) != F.col("alias_norm"))
    n = bad.count()
    print(f"normalisation check: {n} of {aliases.count()} aliases differ between Python and Spark")
    for r in bad.limit(5).collect():
        print("   ", r.alias, "|", r.alias_norm)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--pause", action="store_true", help="keep Spark open for UI screenshots")
    ap.add_argument("--resample", action="store_true",
                    help="overwrite data/logs/stage3_match_sample.csv with a fresh random sample")
    args = ap.parse_args()
    spark = get_spark("stage3-match")
    for path in (INSTITUTIONS_CSV, ALIASES_CSV):
        if not path.exists():
            raise SystemExit(f"{path} is missing: run Stage 2 first (python src/scrape.py)")
    check_normalize(spark)
    authors = spark.read.parquet(str(AUTHORS))
    institutions = load_institutions(spark).cache()
    aliases = load_aliases(spark, institutions).cache()
    print(f"{institutions.count()} institutions "
          f"({institutions.filter(F.col('source') == 'manual').count()} from the manual list), "
          f"{aliases.count()} name variants ({aliases.filter('ambiguous').count()} ambiguous)")

    with step("affiliation parts and countries", spark) as s:
        affs, parts = affiliation_parts(authors)
        affs, parts = affs.cache(), parts.cache()
        s["rows"] = parts.count()
        print(f"   {affs.count():,} distinct affiliations")

    with step("exact match", spark) as s:
        exact = match_exact(parts, aliases).cache()
        save_explain(exact, "match_exact")
        s["rows"] = exact.count()

    with step("word-based match", spark) as s:
        rest = parts.join(exact.select("aff_id", "part_norm"), ["aff_id", "part_norm"], "left_anti")
        words = match_words(rest, aliases).cache()
        save_explain(words, "match_words")
        s["rows"] = words.count()

    with step("write affiliations", spark) as s:
        matches = exact.unionByName(words)
        per_aff = matches.groupBy("aff_id").agg(
            F.array_sort(F.collect_set("institution_id")).alias("institution_ids"),
            F.when(F.array_contains(F.collect_set("match_type"), "exact"), "exact")
             .otherwise("words").alias("match_type"))
        r = regions(F.col("countries"))
        out = (affs.join(per_aff, "aff_id", "left")
               .withColumn("institution_ids", F.coalesce("institution_ids", F.array().cast("array<string>")))
               .withColumn("match_type", F.coalesce("match_type", F.lit("none")))
               .withColumn("ea_countries", r["ea_countries"])
               .withColumn("other_africa", r["other_africa"])
               .withColumn("outside_africa", r["outside_africa"]))
        write_parquet(out, AFFILIATIONS)
        affiliations = spark.read.parquet(str(AFFILIATIONS))
        s["rows"], s["output"] = affiliations.count(), AFFILIATIONS

    with step("write author_affiliations", spark) as s:
        a = authors.select("paper_id", "pub_year", "author_pos", "full_name", "last_name",
                           "initials", "orcid", F.explode("affiliations").alias("affiliation"))
        joined = a.join(affiliations.drop("aff_id"), "affiliation")
        save_explain(joined, "author_affiliations_join")
        write_parquet(joined, AUTHOR_AFFILIATIONS)
        s["rows"], s["output"] = spark.read.parquet(str(AUTHOR_AFFILIATIONS)).count(), AUTHOR_AFFILIATIONS

    report(spark, affiliations, institutions, resample=args.resample)
    pause_for_spark_ui(spark, args.pause)
    spark.stop()


def report(spark, affiliations, institutions, resample=False):
    aa = spark.read.parquet(str(AUTHOR_AFFILIATIONS))
    inst = institutions.select("institution_id", "name")
    total = aa.count()
    with_country = aa.filter(F.size("countries") > 0).count()
    ea = aa.filter(F.size("ea_countries") > 0)
    n_ea = ea.count()
    print(f"\n{total:,} author-affiliation rows; a country was found for {with_country / total:.1%}")
    print(f"{n_ea:,} rows ({n_ea / total:.1%}) are in East Africa. How they were matched:")
    for r in ea.groupBy("match_type").count().orderBy("match_type").collect():
        print(f"   {r.match_type:6} {r['count']:9,}  {r['count'] / n_ea:.1%}")
    print("Matched rows outside East Africa (institutions abroad with an East African branch "
          f"name, or no country found): {aa.filter((F.size('ea_countries') == 0) & (F.col('match_type') != 'none')).count():,}")

    # For checking by hand: a random sample of matches, and the commonest unmatched parts.
    LOGS.mkdir(parents=True, exist_ok=True)
    sample_path = LOGS / "stage3_match_sample.csv"
    if resample or not sample_path.exists():
        sample = (affiliations.filter("match_type != 'none'")
                  .select("affiliation", F.explode("institution_ids").alias("institution_id"), "match_type")
                  .join(inst, "institution_id").orderBy(F.rand(42)).limit(60).collect())
        with open(sample_path, "w", newline="") as f:
            w = csv.writer(f)
            w.writerow(["match_type", "institution", "affiliation", "correct_yes_no"])
            for r in sample:
                w.writerow([r.match_type, r.name, r.affiliation, ""])
        print(f"Saved {len(sample)} matches to check by hand -> {sample_path}")
    else:
        print(f"Kept existing hand-checked sample -> {sample_path} (use --resample to regenerate)")
    unmatched = (aa.filter((F.size("ea_countries") > 0) & (F.col("match_type") == "none"))
                 .select(F.explode(F.split("affiliation", r"[,;]")).alias("part"))
                 .select(F.trim("part").alias("part"))
                 .filter(F.col("part").rlike(r"(?i)univ|institut|college|centre|center|hospital|programme|program|school|ministry|council|foundation|organi[sz]ation|trust")
                         & ~F.col("part").rlike(r"(?i)^(department|dept|division|unit|faculty|school of|college of|section)\b"))
                 .groupBy("part").count().orderBy(F.desc("count")).limit(40).collect())
    with open(LOGS / "stage3_unmatched_top.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["author_rows", "unmatched_part"])
        for r in unmatched:
            w.writerow([r["count"], r.part])
    print(f"Saved the 40 commonest unmatched East African names -> {LOGS / 'stage3_unmatched_top.csv'}")


if __name__ == "__main__":
    main()
