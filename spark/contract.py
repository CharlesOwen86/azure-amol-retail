"""Shared names, date formats, and silver columns for pandas and PySpark."""

from __future__ import annotations

ENTITIES = ("categories", "products", "sales", "stores", "warranty")

PRODUCT_RENAMES = {
    "Product_ID": "product_id",
    "Product_Name": "product_name",
    "Category_ID": "category_id",
    "Launch_Date": "launch_date",
    "Price": "price",
}

STORE_RENAMES = {
    "Store_ID": "store_id",
    "Store_Name": "store_name",
    "City": "city",
    "Country": "country",
}

SALE_DATE_FORMAT = "%d-%m-%Y"
ISO_DATE_FORMAT = "%Y-%m-%d"
SPARK_SALE_DATE_FORMAT = "dd-MM-yyyy"
SPARK_ISO_DATE_FORMAT = "yyyy-MM-dd"

CATEGORY_COLUMNS = ("category_id", "category_name")
PRODUCT_COLUMNS = ("product_id", "product_name", "category_id", "launch_date", "price")
STORE_COLUMNS = ("store_id", "store_name", "city", "country")
SALE_BRONZE_COLUMNS = ("sale_id", "sale_date", "store_id", "product_id", "quantity")
SALE_SILVER_COLUMNS = (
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
WARRANTY_COLUMNS = ("claim_id", "claim_date", "sale_id", "repair_status")

PRICE_PRECISION = 10
PRICE_SCALE = 2
