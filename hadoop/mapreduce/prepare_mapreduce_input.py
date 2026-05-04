"""
Prepare MapReduce input CSV: user_id,product_id,rating
"""

from __future__ import annotations

import argparse
from pathlib import Path

import pandas as pd


def prepare(input_csv: Path, output_csv: Path) -> int:
    frame = pd.read_csv(input_csv, low_memory=False)
    required = {"user_id", "product_id"}
    if not required.issubset(frame.columns):
        raise ValueError(f"Input must contain columns: {required}")

    if "rating" not in frame.columns:
        frame["rating"] = frame.get("interaction_weight", 1.0)

    frame["rating"] = pd.to_numeric(frame["rating"], errors="coerce").fillna(1.0).clip(1.0, 5.0)
    out = frame[["user_id", "product_id", "rating"]].dropna()
    output_csv.parent.mkdir(parents=True, exist_ok=True)
    out.to_csv(output_csv, index=False, header=False)
    return len(out)


def main() -> None:
    parser = argparse.ArgumentParser(description="Prepare Hadoop MapReduce collaborative input")
    parser.add_argument("--input", default="data/processed/user_interactions.csv")
    parser.add_argument("--output", default="data/processed/mapreduce_input.csv")
    args = parser.parse_args()

    rows = prepare(Path(args.input), Path(args.output))
    print(f"Wrote {rows} rows to {args.output}")


if __name__ == "__main__":
    main()
