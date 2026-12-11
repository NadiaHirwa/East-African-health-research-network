"""Stage 3, step 5: TF-IDF of titles and abstracts (Chapter 11), for topics and the recommender.

Input:  data/silver/papers (step 1)
Output: data/gold/tfidf_model/  the fitted pipeline (tokenizer, stop words, word pairs,
                                vocabulary, IDF), to turn a new research idea into a vector
        data/gold/paper_tfidf/  one row per paper: its TF-IDF vector, scaled to length 1
                                so that cosine similarity is a dot product

Terms are single words and pairs of words ("climate change", "maternal health"),
kept when they appear in at least 10 papers and in at most half of them.

Run from the repository root:
    python src/tfidf.py
"""
import argparse

from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.feature import (IDF, CountVectorizer, NGram, Normalizer, RegexTokenizer,
                                SQLTransformer, StopWordsRemover)
from pyspark.sql import functions as F, types as T

from spark_utils import GOLD, SILVER, folder_mb, get_spark, pause_for_spark_ui, step, write_parquet

PAPERS = SILVER / "papers"
MODEL = GOLD / "tfidf_model"
PAPER_TFIDF = GOLD / "paper_tfidf"

# Words that every abstract uses and that say nothing about its topic.
DOMAIN_STOP_WORDS = [
    "background", "methods", "method", "results", "result", "conclusion", "conclusions",
    "objective", "objectives", "aim", "aims", "introduction", "study", "studies", "using",
    "used", "use", "also", "among", "however", "may", "can", "one", "two", "three", "well",
    "within", "including", "based", "total", "found", "compared", "associated", "significant",
    "significantly", "higher", "lower", "across", "high", "low", "increased", "showed", "show",
    "conducted", "identified", "findings", "further", "need", "important", "overall",
]


def build_pipeline(vocab_size=50000, min_df=10, max_df=0.5):
    stop = StopWordsRemover.loadDefaultStopWords("english") + DOMAIN_STOP_WORDS
    return Pipeline(stages=[
        RegexTokenizer(inputCol="text", outputCol="tokens", pattern=r"[^a-z]+", minTokenLength=3),
        StopWordsRemover(inputCol="tokens", outputCol="words", stopWords=stop),
        NGram(n=2, inputCol="words", outputCol="pairs"),
        SQLTransformer(statement="SELECT *, concat(words, pairs) AS terms FROM __THIS__"),
        CountVectorizer(inputCol="terms", outputCol="counts", vocabSize=vocab_size,
                        minDF=min_df, maxDF=max_df),
        IDF(inputCol="counts", outputCol="tfidf"),
        Normalizer(inputCol="tfidf", outputCol="features", p=2.0),
    ])


def documents(papers):
    return (papers.select("paper_id", "pub_year", "title",
                          F.concat_ws(". ", "title", F.coalesce("abstract", F.lit(""))).alias("text"))
            .filter(F.length("text") > 20))


def top_terms(vector, vocabulary, k=8):
    best = sorted(zip(vector.indices, vector.values), key=lambda x: -x[1])[:k]
    return [vocabulary[i] for i, _ in best]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--pause", action="store_true", help="keep Spark open for UI screenshots")
    args = ap.parse_args()
    spark = get_spark("stage3-tfidf")
    docs = documents(spark.read.parquet(str(PAPERS))).cache()

    with step("fit TF-IDF pipeline", spark) as s:
        model = build_pipeline().fit(docs)
        model.write().overwrite().save(str(MODEL))
        s["rows"], s["output"] = docs.count(), MODEL

    with step("write paper TF-IDF vectors", spark) as s:
        vectors = model.transform(docs).select("paper_id", "pub_year", "features")
        write_parquet(vectors, PAPER_TFIDF)
        s["rows"], s["output"] = spark.read.parquet(str(PAPER_TFIDF)).count(), PAPER_TFIDF

    model = PipelineModel.load(str(MODEL))
    vocabulary = model.stages[4].vocabulary
    vectors = spark.read.parquet(str(PAPER_TFIDF))
    # ML vectors cannot go through Arrow, which Spark 4 uses for Python UDFs by default.
    nnz = F.udf(lambda v: len(v.indices), T.IntegerType(), useArrow=False)
    avg_terms = vectors.select(F.avg(nnz("features"))).first()[0]
    pairs = sum(" " in t for t in vocabulary)
    print(f"\n{vectors.count():,} papers, vocabulary of {len(vocabulary):,} terms "
          f"({pairs:,} word pairs); {avg_terms:.0f} terms per paper on average")
    print(f"Sparse vectors on disk: {folder_mb(PAPER_TFIDF):.1f} MB "
          f"(a dense table would be {vectors.count() * len(vocabulary) * 8 / 1e9:.1f} GB)")

    # Checks by eye: do the top terms describe the paper? Does the nearest paper match?
    sample = (vectors.join(docs.select("paper_id", "title"), "paper_id")
              .orderBy(F.rand(5)).limit(3).collect())
    for r in sample:
        print(f"\n  {r.title[:110]}\n    -> {top_terms(r.features, vocabulary)}")
    query = model.transform(spark.createDataFrame(
        [("climate change and childhood diarrhoea in East Africa",)], ["text"])).first().features
    dot = F.udf(lambda v: float(v.dot(query)), T.DoubleType(), useArrow=False)
    print("\nNearest papers to 'climate change and childhood diarrhoea in East Africa' (cosine):")
    for r in (vectors.withColumn("cosine", dot("features")).orderBy(F.desc("cosine")).limit(5)
              .join(docs.select("paper_id", "title"), "paper_id").orderBy(F.desc("cosine")).collect()):
        print(f"  {r.cosine:.3f}  {r.title[:110]}")
    pause_for_spark_ui(spark, args.pause)
    spark.stop()


if __name__ == "__main__":
    main()
