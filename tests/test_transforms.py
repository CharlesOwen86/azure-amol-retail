from __future__ import annotations

from pathlib import Path

import pandas as pd
import pytest

from spark.contract import CATEGORY_COLUMNS, SALE_SILVER_COLUMNS
from spark.transforms import (
    clean_categories,
    clean_products,
    clean_sales,
    clean_stores,
    clean_warranty,
)


def _csv(source_dir: Path, name: str) -> pd.DataFrame:
    return pd.read_csv(source_dir / name, dtype="string")


def test_categories_drop_nulls_dups_and_trim(source_dir: Path) -> None:
    raw = _csv(source_dir, "categories.csv")
    cleaned = clean_categories(raw)
    assert list(cleaned.columns) == list(CATEGORY_COLUMNS)
    assert len(raw) == 7
    assert len(cleaned) == 5
    assert list(cleaned["category_id"]) == ["CAT-01", "CAT-02", "CAT-03", "CAT-04", "CAT-05"]
    audio = cleaned.set_index("category_id").loc["CAT-02", "category_name"]
    assert audio == "Audio"


def test_products_rename_dates_and_price(source_dir: Path) -> None:
    cleaned = clean_products(_csv(source_dir, "products.csv"))
    assert "Product_ID" not in cleaned.columns
    assert set(cleaned["product_id"]) == {
        "HV-1001",
        "HV-1002",
        "HV-2001",
        "HV-2002",
        "HV-3001",
        "HV-3002",
        "HV-4001",
        "HV-5001",
    }
    row = cleaned.set_index("product_id").loc["HV-2001"]
    assert float(row["price"]) == pytest.approx(79.99)
    assert str(row["launch_date"].date()) == "2022-11-01"


def test_stores_rename_and_dedupe(source_dir: Path) -> None:
    raw = _csv(source_dir, "stores.csv")
    cleaned = clean_stores(raw)
    assert len(raw) == 5
    assert len(cleaned) == 4
    assert "Store_ID" not in cleaned.columns
    assert set(cleaned["store_id"]) == {"ST-01", "ST-02", "ST-03", "ST-04"}


def test_sales_filter_join_and_amounts(source_dir: Path) -> None:
    products = clean_products(_csv(source_dir, "products.csv"))
    cleaned = clean_sales(_csv(source_dir, "sales.csv"), products)
    assert list(cleaned.columns) == list(SALE_SILVER_COLUMNS)
    assert len(cleaned) == 9
    assert "SL-1009" not in set(cleaned["sale_id"])
    assert "SL-1010" not in set(cleaned["sale_id"])
    first = cleaned.set_index("sale_id").loc["SL-1001"]
    assert int(first["quantity"]) == 1
    assert float(first["total_amount"]) == pytest.approx(899.00)
    assert int(first["sales_year"]) == 2024
    assert int(first["sales_month"]) == 3
    cable = cleaned.set_index("sale_id").loc["SL-1006"]
    assert float(cable["total_amount"]) == pytest.approx(79.96)


def test_warranty_upper_status(source_dir: Path) -> None:
    cleaned = clean_warranty(_csv(source_dir, "warranty.csv"))
    assert len(cleaned) == 5
    statuses = set(cleaned["repair_status"])
    assert statuses == {"COMPLETED", "PENDING", "IN PROGRESS", "REJECTED"}
    assert str(cleaned.set_index("claim_id").loc["CL-01", "claim_date"].date()) == "2024-03-20"


def test_missing_columns_raise() -> None:
    with pytest.raises(ValueError, match="missing category columns"):
        clean_categories(pd.DataFrame({"category_id": ["x"]}))
