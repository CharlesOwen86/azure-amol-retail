"""Land bronze CSVs and write silver parquet with pandas + pyarrow. No Azure."""

from __future__ import annotations

import logging
from pathlib import Path

import pandas as pd

from spark.cli import parse_args
from spark.ingest import land_bronze, load_manifest
from spark.paths import bronze_file, silver_entity_dir
from spark.transforms import (
    clean_categories,
    clean_products,
    clean_sales,
    clean_stores,
    clean_warranty,
)

LOGGER = logging.getLogger("harbor_volt.local")


def _read_csv(path: Path) -> pd.DataFrame:
    return pd.read_csv(path, dtype="string")


def _write_parquet(frame: pd.DataFrame, dest: Path) -> Path:
    dest.mkdir(parents=True, exist_ok=True)
    path = dest / "part-00000.parquet"
    frame.to_parquet(path, index=False)
    return path


def run(source_dir: str, manifest_path: str, lake: str, skip_ingest: bool = False) -> dict[str, int | str]:
    lake_path = Path(lake)
    items = load_manifest(Path(manifest_path))
    if not skip_ingest:
        land_bronze(Path(source_dir), lake_path, items)

    by_folder = {item["bronze_folder"]: item for item in items}

    categories = clean_categories(
        _read_csv(bronze_file(lake_path, "categories", by_folder["categories"]["bronze_file"]))
    )
    products = clean_products(
        _read_csv(bronze_file(lake_path, "products", by_folder["products"]["bronze_file"]))
    )
    stores = clean_stores(_read_csv(bronze_file(lake_path, "stores", by_folder["stores"]["bronze_file"])))
    sales = clean_sales(
        _read_csv(bronze_file(lake_path, "sales", by_folder["sales"]["bronze_file"])),
        products,
    )
    warranty = clean_warranty(
        _read_csv(bronze_file(lake_path, "warranty", by_folder["warranty"]["bronze_file"]))
    )

    counts = {
        "categories": len(categories),
        "products": len(products),
        "stores": len(stores),
        "sales": len(sales),
        "warranty": len(warranty),
    }
    _write_parquet(categories, silver_entity_dir(lake_path, "categories"))
    _write_parquet(products, silver_entity_dir(lake_path, "products"))
    _write_parquet(stores, silver_entity_dir(lake_path, "stores"))
    _write_parquet(sales, silver_entity_dir(lake_path, "sales"))
    _write_parquet(warranty, silver_entity_dir(lake_path, "warranty"))
    LOGGER.info("silver rows %s", counts)
    return {**counts, "lake": str(lake_path)}


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    args = parse_args(argv)
    stats = run(args.source, args.manifest, args.lake, skip_ingest=args.skip_ingest)
    print(
        "local_run: "
        f"categories={stats['categories']} products={stats['products']} "
        f"stores={stats['stores']} sales={stats['sales']} warranty={stats['warranty']} "
        f"-> {stats['lake']}/silver"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
