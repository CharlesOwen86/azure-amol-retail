from __future__ import annotations

from pathlib import Path

import pandas as pd

from spark.ingest import run as ingest_run
from spark.local_run import run


def test_ingest_lands_five_bronze_csvs(source_dir: Path, manifest_path: Path, tmp_path: Path) -> None:
    lake = tmp_path / "lake"
    stats = ingest_run(str(source_dir), str(manifest_path), str(lake))
    assert stats["files"] == 5
    for folder in ("categories", "products", "sales", "stores", "warranty"):
        assert (lake / "bronze" / folder / f"{folder}.csv").is_file()


def test_local_run_writes_silver_parquet(source_dir: Path, manifest_path: Path, tmp_path: Path) -> None:
    lake = tmp_path / "lake"
    stats = run(str(source_dir), str(manifest_path), str(lake))
    assert stats["categories"] == 5
    assert stats["products"] == 8
    assert stats["stores"] == 4
    assert stats["sales"] == 9
    assert stats["warranty"] == 5
    sales = pd.read_parquet(lake / "silver" / "sales")
    assert float(sales["total_amount"].sum()) > 0
    assert (lake / "silver" / "categories" / "part-00000.parquet").is_file()
