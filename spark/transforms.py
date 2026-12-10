"""Pandas silver transforms used by tests and ``python -m spark.local_run``."""

from __future__ import annotations

import pandas as pd

from spark.contract import (
    CATEGORY_COLUMNS,
    ISO_DATE_FORMAT,
    PRODUCT_COLUMNS,
    PRODUCT_RENAMES,
    SALE_BRONZE_COLUMNS,
    SALE_DATE_FORMAT,
    SALE_SILVER_COLUMNS,
    STORE_COLUMNS,
    STORE_RENAMES,
    WARRANTY_COLUMNS,
)


def _missing(frame: pd.DataFrame, columns: tuple[str, ...]) -> list[str]:
    return [column for column in columns if column not in frame.columns]


def _non_empty(series: pd.Series) -> pd.Series:
    text = series.astype("string").str.strip()
    return text.notna() & ~text.isin(["", "<NA>", "nan", "None"])


def _money(series: pd.Series) -> pd.Series:
    return pd.to_numeric(series, errors="coerce").round(2)


def clean_categories(frame: pd.DataFrame) -> pd.DataFrame:
    missing = _missing(frame, CATEGORY_COLUMNS)
    if missing:
        raise ValueError(f"missing category columns: {missing}")
    out = frame.loc[:, list(CATEGORY_COLUMNS)].copy()
    out["category_id"] = out["category_id"].astype("string").str.strip()
    out["category_name"] = out["category_name"].astype("string").str.strip()
    out = out.loc[_non_empty(out["category_id"])]
    out = out.drop_duplicates(subset=["category_id"], keep="first")
    return out.reset_index(drop=True)


def clean_products(frame: pd.DataFrame) -> pd.DataFrame:
    renamed = frame.rename(columns=PRODUCT_RENAMES)
    missing = _missing(renamed, PRODUCT_COLUMNS)
    if missing:
        raise ValueError(f"missing product columns: {missing}")
    out = renamed.loc[:, list(PRODUCT_COLUMNS)].copy()
    out["product_id"] = out["product_id"].astype("string").str.strip()
    out["product_name"] = out["product_name"].astype("string").str.strip()
    out["category_id"] = out["category_id"].astype("string").str.strip()
    out["launch_date"] = pd.to_datetime(out["launch_date"], format=ISO_DATE_FORMAT, errors="coerce")
    out["price"] = _money(out["price"])
    out = out.loc[_non_empty(out["product_id"])]
    out = out.dropna(subset=["launch_date", "price"])
    out = out.drop_duplicates(subset=["product_id"], keep="first")
    return out.reset_index(drop=True)


def clean_stores(frame: pd.DataFrame) -> pd.DataFrame:
    renamed = frame.rename(columns=STORE_RENAMES)
    missing = _missing(renamed, STORE_COLUMNS)
    if missing:
        raise ValueError(f"missing store columns: {missing}")
    out = renamed.loc[:, list(STORE_COLUMNS)].copy()
    for column in STORE_COLUMNS:
        out[column] = out[column].astype("string").str.strip()
    out = out.loc[_non_empty(out["store_id"])]
    out = out.drop_duplicates(subset=["store_id"], keep="first")
    return out.reset_index(drop=True)


def clean_sales(frame: pd.DataFrame, products: pd.DataFrame) -> pd.DataFrame:
    missing = _missing(frame, SALE_BRONZE_COLUMNS)
    if missing:
        raise ValueError(f"missing sales columns: {missing}")
    if "product_id" not in products.columns or "price" not in products.columns:
        raise ValueError("silver products must include product_id and price")
    out = frame.loc[:, list(SALE_BRONZE_COLUMNS)].copy()
    out["sale_id"] = out["sale_id"].astype("string").str.strip()
    out["store_id"] = out["store_id"].astype("string").str.strip()
    out["product_id"] = out["product_id"].astype("string").str.strip()
    out["sale_date"] = pd.to_datetime(out["sale_date"], format=SALE_DATE_FORMAT, errors="coerce")
    out["quantity"] = pd.to_numeric(out["quantity"], errors="coerce")
    out = out.loc[_non_empty(out["sale_id"])]
    out = out.dropna(subset=["sale_date", "quantity"])
    out = out.loc[out["quantity"] > 0]
    out = out.drop_duplicates(subset=["sale_id"], keep="first")
    priced = products.loc[:, ["product_id", "price"]].drop_duplicates(subset=["product_id"])
    out = out.merge(priced, on="product_id", how="inner")
    out["quantity"] = out["quantity"].astype(int)
    out["total_amount"] = (out["quantity"] * out["price"]).round(2)
    out["sales_year"] = out["sale_date"].dt.year.astype(int)
    out["sales_month"] = out["sale_date"].dt.month.astype(int)
    return out.loc[:, list(SALE_SILVER_COLUMNS)].reset_index(drop=True)


def clean_warranty(frame: pd.DataFrame) -> pd.DataFrame:
    missing = _missing(frame, WARRANTY_COLUMNS)
    if missing:
        raise ValueError(f"missing warranty columns: {missing}")
    out = frame.loc[:, list(WARRANTY_COLUMNS)].copy()
    out["claim_id"] = out["claim_id"].astype("string").str.strip()
    out["sale_id"] = out["sale_id"].astype("string").str.strip()
    out["claim_date"] = pd.to_datetime(out["claim_date"], format=ISO_DATE_FORMAT, errors="coerce")
    out["repair_status"] = out["repair_status"].astype("string").str.strip().str.upper()
    out = out.loc[_non_empty(out["claim_id"])]
    out = out.dropna(subset=["claim_date"])
    out = out.drop_duplicates(subset=["claim_id"], keep="first")
    return out.reset_index(drop=True)
