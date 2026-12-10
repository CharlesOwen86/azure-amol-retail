"""Local lake layout. Azure uses the same folder names inside ADLS containers."""

from __future__ import annotations

from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
SOURCE_DIR = REPO_ROOT / "data" / "source"
CONTROL_DIR = REPO_ROOT / "data" / "control"
LAKE_DIR = REPO_ROOT / "data" / "lake"
BRONZE_DIR = LAKE_DIR / "bronze"
SILVER_DIR = LAKE_DIR / "silver"
GOLD_DIR = LAKE_DIR / "gold"
MANIFEST_PATH = CONTROL_DIR / "ingest_manifest.json"
ADF_DIR = REPO_ROOT / "adf"


def bronze_file(lake: Path, folder: str, filename: str) -> Path:
    return Path(lake) / "bronze" / folder / filename


def silver_entity_dir(lake: Path, entity: str) -> Path:
    return Path(lake) / "silver" / entity


def abfss_uri(account: str, container: str, *parts: str) -> str:
    suffix = "/".join(part.strip("/") for part in parts if part)
    return f"abfss://{container}@{account}.dfs.core.windows.net/{suffix}"
