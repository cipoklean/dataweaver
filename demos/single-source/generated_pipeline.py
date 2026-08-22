"""
Generated DataWeaver pipeline.

This file is standalone Python. It does not import DataWeaver. It reads a CSV
source, applies ordered transforms, and writes a CSV sink.
"""

from __future__ import annotations

import logging
import os
import sys
from pathlib import Path

import pandas as pd

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    stream=sys.stdout,
)

PIPELINE_NAME = "customers_to_adults"
SOURCE_PATH = Path(os.environ.get("SOURCE_PATH", "mock_input.csv"))
SINK_PATH = Path(os.environ.get("SINK_PATH", "mock_expected.csv"))


def _check_column(dataframe: pd.DataFrame, column: str) -> None:
    if column not in dataframe.columns:
        raise KeyError(f"Required column {column!r} not found in source")


def run_pipeline() -> int:
    logging.info("Pipeline: %s", PIPELINE_NAME)
    logging.info("Reading source: %s", SOURCE_PATH)

    if not SOURCE_PATH.exists():
        logging.error("Source file not found: %s", SOURCE_PATH)
        return 1

    dataframe = pd.read_csv(SOURCE_PATH)
    initial_count = len(dataframe)
    logging.info("Initial rows: %d", initial_count)

    if initial_count == 0:
        logging.warning("Source file is empty: %s", SOURCE_PATH)

    # Step 1: drop_null on age
    _check_column(dataframe, "age")
    dataframe = dataframe.dropna(subset=["age"])
    logging.info("After drop_null age: %d rows", len(dataframe))

    # Step 2: filter age > 18
    _check_column(dataframe, "age")
    dataframe = dataframe.loc[dataframe["age"] > 18, :].copy()
    logging.info("After filter age > 18: %d rows", len(dataframe))

    # Step 3: rename_column age -> customer_age
    _check_column(dataframe, "age")
    if "customer_age" in dataframe.columns:
        raise KeyError("Destination column customer_age already exists")
    dataframe = dataframe.rename(columns={"age": "customer_age"})
    logging.info("After rename age -> customer_age: %d rows", len(dataframe))

    SINK_PATH.parent.mkdir(parents=True, exist_ok=True)
    dataframe.to_csv(SINK_PATH, index=False)
    logging.info("Wrote sink: %s (%d rows)", SINK_PATH, len(dataframe))

    return 0


if __name__ == "__main__":
    sys.exit(run_pipeline())
