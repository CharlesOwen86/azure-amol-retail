"""PySpark bronze CSV -> silver parquet. Same rules as ``spark.transforms``.

Runs on this PC (``local[*]``, file paths) or Azure Databricks (``abfss://``).
PySpark is imported only when the job runs. This PC may need Java 8/11/17.
"""

from __future__ import annotations

import logging
import sys
from pathlib import Path

_HERE = Path(__file__).resolve().parent
_ROOT = _HERE.parent if _HERE.name == "spark" else _HERE
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

from spark.cli import parse_args  # noqa: E402
from spark.contract import (  # noqa: E402
    PRICE_PRECISION,
    PRICE_SCALE,
    PRODUCT_RENAMES,
    SPARK_ISO_DATE_FORMAT,
    SPARK_SALE_DATE_FORMAT,
    STORE_RENAMES,
)
from spark.ingest import load_manifest  # noqa: E402
from spark.paths import abfss_uri, bronze_file, silver_entity_dir  # noqa: E402

LOGGER = logging.getLogger("harbor_volt.job")


def build_spark(app_name: str, master: str):
    from pyspark.sql import SparkSession

    spark = (
        SparkSession.builder.appName(app_name)
        .master(master)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def _read_csv(spark, uri: str):
    return spark.read.option("header", True).option("inferSchema", False).csv(uri)


def _write_parquet(frame, uri: str) -> None:
    frame.write.mode("overwrite").parquet(uri)


def _source_uri(lake: Path, account: str, container: str, folder: str, filename: str) -> str:
    if account:
        return abfss_uri(account, container, folder, filename)
    return bronze_file(lake, folder, filename).as_posix()


def _sink_uri(lake: Path, account: str, container: str, entity: str) -> str:
    if account:
        return abfss_uri(account, container, entity)
    return silver_entity_dir(lake, entity).as_posix()


def transform_all(spark, lake: Path, account: str, items: list[dict[str, str]]):
    from pyspark.sql import functions as F
    from pyspark.sql.types import DecimalType

    by_folder = {item["bronze_folder"]: item for item in items}
    price_type = DecimalType(PRICE_PRECISION, PRICE_SCALE)

    categories = (
        _read_csv(spark, _source_uri(lake, account, "bronze", "categories", by_folder["categories"]["bronze_file"]))
        .select("category_id", "category_name")
        .withColumn("category_id", F.trim(F.col("category_id")))
        .withColumn("category_name", F.trim(F.col("category_name")))
        .filter(F.col("category_id").isNotNull() & (F.col("category_id") != ""))
        .dropDuplicates(["category_id"])
    )

    products_raw = _read_csv(
        spark, _source_uri(lake, account, "bronze", "products", by_folder["products"]["bronze_file"])
    )
    for old, new in PRODUCT_RENAMES.items():
        if old in products_raw.columns:
            products_raw = products_raw.withColumnRenamed(old, new)
    products = (
        products_raw.select("product_id", "product_name", "category_id", "launch_date", "price")
        .withColumn("product_id", F.trim(F.col("product_id")))
        .withColumn("product_name", F.trim(F.col("product_name")))
        .withColumn("category_id", F.trim(F.col("category_id")))
        .withColumn("launch_date", F.to_date("launch_date", SPARK_ISO_DATE_FORMAT))
        .withColumn("price", F.col("price").cast(price_type))
        .filter(F.col("product_id").isNotNull() & (F.col("product_id") != ""))
        .dropna(subset=["launch_date", "price"])
        .dropDuplicates(["product_id"])
    )

    stores_raw = _read_csv(spark, _source_uri(lake, account, "bronze", "stores", by_folder["stores"]["bronze_file"]))
    for old, new in STORE_RENAMES.items():
        if old in stores_raw.columns:
            stores_raw = stores_raw.withColumnRenamed(old, new)
    stores = (
        stores_raw.select("store_id", "store_name", "city", "country")
        .select(*[F.trim(F.col(column)).alias(column) for column in ("store_id", "store_name", "city", "country")])
        .filter(F.col("store_id").isNotNull() & (F.col("store_id") != ""))
        .dropDuplicates(["store_id"])
    )

    sales_raw = _read_csv(spark, _source_uri(lake, account, "bronze", "sales", by_folder["sales"]["bronze_file"]))
    sales = (
        sales_raw.select("sale_id", "sale_date", "store_id", "product_id", "quantity")
        .withColumn("sale_id", F.trim(F.col("sale_id")))
        .withColumn("store_id", F.trim(F.col("store_id")))
        .withColumn("product_id", F.trim(F.col("product_id")))
        .withColumn("sale_date", F.to_date("sale_date", SPARK_SALE_DATE_FORMAT))
        .withColumn("quantity", F.col("quantity").cast("int"))
        .filter(F.col("sale_id").isNotNull() & (F.col("sale_id") != ""))
        .filter(F.col("quantity") > 0)
        .dropna(subset=["sale_date"])
        .dropDuplicates(["sale_id"])
        .join(products.select("product_id", "price"), on="product_id", how="inner")
        .withColumn("total_amount", (F.col("quantity") * F.col("price")).cast(price_type))
        .withColumn("sales_year", F.year("sale_date"))
        .withColumn("sales_month", F.month("sale_date"))
        .select(
            "sale_id",
            "sale_date",
            "store_id",
            "product_id",
            "quantity",
            "price",
            "total_amount",
            "sales_year",
            "sales_month",
        )
    )

    warranty = (
        _read_csv(spark, _source_uri(lake, account, "bronze", "warranty", by_folder["warranty"]["bronze_file"]))
        .select("claim_id", "claim_date", "sale_id", "repair_status")
        .withColumn("claim_id", F.trim(F.col("claim_id")))
        .withColumn("sale_id", F.trim(F.col("sale_id")))
        .withColumn("claim_date", F.to_date("claim_date", SPARK_ISO_DATE_FORMAT))
        .withColumn("repair_status", F.upper(F.trim(F.col("repair_status"))))
        .filter(F.col("claim_id").isNotNull() & (F.col("claim_id") != ""))
        .dropna(subset=["claim_date"])
        .dropDuplicates(["claim_id"])
    )

    _write_parquet(categories, _sink_uri(lake, account, "silver", "categories"))
    _write_parquet(products, _sink_uri(lake, account, "silver", "products"))
    _write_parquet(stores, _sink_uri(lake, account, "silver", "stores"))
    _write_parquet(sales, _sink_uri(lake, account, "silver", "sales"))
    _write_parquet(warranty, _sink_uri(lake, account, "silver", "warranty"))
    return {
        "categories": categories.count(),
        "products": products.count(),
        "stores": stores.count(),
        "sales": sales.count(),
        "warranty": warranty.count(),
    }


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    args = parse_args(argv)
    lake = Path(args.lake)
    items = load_manifest(Path(args.manifest))
    spark = build_spark(args.app_name, args.master)
    try:
        counts = transform_all(spark, lake, args.adls_account, items)
    finally:
        spark.stop()
    LOGGER.info("spark silver rows %s", counts)
    print(
        "spark_job: "
        f"categories={counts['categories']} products={counts['products']} "
        f"stores={counts['stores']} sales={counts['sales']} warranty={counts['warranty']}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
