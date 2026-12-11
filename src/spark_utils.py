"""Shared helpers for the Stage 3 Spark jobs.

- get_spark(): a local Spark session with laptop-friendly settings (the same
  settings as the course's bda.spark()).
- Evidence: every step records how long it took and how many rows it wrote
  (data/logs/stage3_timings.csv), and heavy steps save their query plan from
  explain() in data/logs/explain/, for the "thinking about scale" part.
"""
import contextlib
import csv
import io
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DATA = ROOT / "data"
BRONZE = DATA / "bronze"
SILVER = DATA / "silver"
GOLD = DATA / "gold"
LOGS = DATA / "logs"
TIMINGS = LOGS / "stage3_timings.csv"
EXPLAIN_DIR = LOGS / "explain"

EAST_AFRICA = ["Rwanda", "Kenya", "Uganda", "Tanzania", "Burundi"]


def get_spark(app="ea-health-stage3", memory=None, shuffle_partitions=16):
    """Start (or reuse) a local Spark session.

    Driver memory can be set with the SPARK_MEMORY environment variable
    (default 4g; use 6g or more if your computer has 16 GB).
    """
    from pyspark.sql import SparkSession
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    memory = memory or os.environ.get("SPARK_MEMORY", "4g")
    spark = (
        SparkSession.builder.appName(app)
        .master("local[*]")
        .config("spark.driver.memory", memory)
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.sql.execution.arrow.pyspark.enabled", "true")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def folder_mb(path):
    """Size on disk of a file or folder, in MB."""
    path = Path(path)
    if path.is_file():
        return path.stat().st_size / 1e6
    return sum(f.stat().st_size for f in path.rglob("*") if f.is_file()) / 1e6


@contextlib.contextmanager
def step(name, spark=None):
    """Time a block of work and append one line to data/logs/stage3_timings.csv.

    Use it as:  with step("dedupe papers") as s: ...; s["rows"] = df.count()
    """
    info = {"rows": "", "output": ""}
    start = time.perf_counter()
    print(f"-- {name}")
    yield info
    seconds = time.perf_counter() - start
    row = {
        "finished_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "step": name,
        "seconds": round(seconds, 1),
        "rows": info["rows"],
        "output_mb": round(folder_mb(info["output"]), 2) if info["output"] else "",
        "shuffle_partitions": spark.conf.get("spark.sql.shuffle.partitions") if spark else "",
        "cores": spark.sparkContext.defaultParallelism if spark else "",
    }
    LOGS.mkdir(parents=True, exist_ok=True)
    new = not TIMINGS.exists()
    with open(TIMINGS, "a", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(row))
        if new:
            w.writeheader()
        w.writerow(row)
    rows = f", {info['rows']:,} rows" if isinstance(info["rows"], int) else ""
    print(f"   {seconds:.1f} s{rows}")


def save_explain(df, name):
    """Save the formatted query plan of a DataFrame to data/logs/explain/<name>.txt."""
    EXPLAIN_DIR.mkdir(parents=True, exist_ok=True)
    buffer = io.StringIO()
    with contextlib.redirect_stdout(buffer):
        df.explain(mode="formatted")
    path = EXPLAIN_DIR / f"{name}.txt"
    path.write_text(buffer.getvalue())
    return path


def write_parquet(df, path, partition_by=None):
    """Write a DataFrame as Parquet, replacing any earlier output."""
    writer = df.write.mode("overwrite")
    if partition_by:
        writer = writer.partitionBy(partition_by)
    writer.parquet(str(path))
    return path


def pause_for_spark_ui(spark, enabled):
    """Keep Spark running so you can take Spark UI screenshots (http://localhost:4040)."""
    if enabled:
        print(f"\nSpark UI: {spark.sparkContext.uiWebUrl}  -- press Enter to stop Spark")
        input()
