"""Argparse shared by local pandas, ingest, and the optional PySpark job."""

from __future__ import annotations

import argparse
import os
from pathlib import Path

from spark.paths import LAKE_DIR, MANIFEST_PATH, SOURCE_DIR

REPO_ROOT = Path(__file__).resolve().parents[1]


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Ingest Harbor Volt CSVs to bronze and write silver parquet.",
    )
    parser.add_argument(
        "--source",
        default=os.environ.get("SOURCE_DIR", str(SOURCE_DIR)),
        help="Folder of sample CSVs (ADF HTTP source stand-in)",
    )
    parser.add_argument(
        "--manifest",
        default=os.environ.get("MANIFEST_PATH", str(MANIFEST_PATH)),
        help="JSON array Lookup reads in ADF",
    )
    parser.add_argument(
        "--lake",
        default=os.environ.get("LAKE_DIR", str(LAKE_DIR)),
        help="Local lake root with bronze/ silver/ gold/",
    )
    parser.add_argument(
        "--skip-ingest",
        action="store_true",
        help="Transform bronze only (bronze already landed)",
    )
    parser.add_argument(
        "--app-name",
        default=os.environ.get("SPARK_APP_NAME", "harbor-volt-silver"),
    )
    parser.add_argument(
        "--master",
        default=os.environ.get("SPARK_MASTER", "local[*]"),
        help="Spark master. Ignored by pandas local_run.",
    )
    parser.add_argument(
        "--adls-account",
        default=os.environ.get("ADLS_ACCOUNT_NAME", ""),
        help="Optional ADLS account for abfss:// URIs (PySpark on Databricks)",
    )
    return parser.parse_args(argv)
