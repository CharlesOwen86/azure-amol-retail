from __future__ import annotations

from spark.contract import PRODUCT_RENAMES, STORE_RENAMES
from spark.job import _sink_uri, _source_uri
from spark.paths import REPO_ROOT, abfss_uri, bronze_file, silver_entity_dir


def test_abfss_and_local_uris() -> None:
    lake = REPO_ROOT / "data" / "lake"
    local_src = _source_uri(lake, "", "bronze", "sales", "sales.csv")
    assert local_src == bronze_file(lake, "sales", "sales.csv").as_posix()
    cloud_src = _source_uri(lake, "harborvoltlake", "bronze", "sales", "sales.csv")
    assert cloud_src == abfss_uri("harborvoltlake", "bronze", "sales", "sales.csv")
    assert _sink_uri(lake, "", "silver", "sales") == silver_entity_dir(lake, "sales").as_posix()
    assert "Product_ID" in PRODUCT_RENAMES
    assert STORE_RENAMES["Store_ID"] == "store_id"
