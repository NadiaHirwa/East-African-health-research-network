"""Run all of Stage 3 in order, each step in its own Spark session.

    python src/stage3.py                 # every step
    python src/stage3.py --from network  # start at one step (earlier outputs must exist)

Needs the Stage 1 bronze (data/bronze/source=europepmc) and the Stage 2 tables
(data/silver/institutions.csv and institution_aliases.csv).
"""
import argparse
import subprocess
import sys
import time
from pathlib import Path

from spark_utils import BRONZE, SILVER

SRC = Path(__file__).resolve().parent
STEPS = ["papers", "match", "collaboration", "network", "tfidf"]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--from", dest="start", choices=STEPS, default=STEPS[0])
    args = ap.parse_args()
    if not (BRONZE / "source=europepmc").exists():
        raise SystemExit("data/bronze/source=europepmc is missing: run Stage 1 (python src/collect.py) "
                         "or copy the shared bronze folder into data/bronze/")
    if not (SILVER / "institutions.csv").exists():
        raise SystemExit("data/silver/institutions.csv is missing: run Stage 2 (python src/scrape.py)")
    start = time.perf_counter()
    for name in STEPS[STEPS.index(args.start):]:
        print(f"\n===== {name}")
        subprocess.run([sys.executable, str(SRC / f"{name}.py")], check=True)
    print(f"\nStage 3 done in {(time.perf_counter() - start) / 60:.1f} minutes")


if __name__ == "__main__":
    main()
