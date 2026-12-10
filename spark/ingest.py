"""Local stand-in for ADF Lookup + ForEach + Copy: land CSVs in bronze folders."""

from __future__ import annotations

import json
import logging
import shutil
from pathlib import Path

from spark.cli import parse_args
from spark.paths import bronze_file

LOGGER = logging.getLogger("harbor_volt.ingest")

REQUIRED_KEYS = ("local_file", "bronze_folder", "bronze_file")


def load_manifest(path: Path) -> list[dict[str, str]]:
    payload = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(payload, list):
        raise ValueError("ingest manifest must be a JSON array (ADF Lookup output.value)")
    rows: list[dict[str, str]] = []
    for index, item in enumerate(payload):
        if not isinstance(item, dict):
            raise ValueError(f"manifest[{index}] is not an object")
        missing = [key for key in REQUIRED_KEYS if key not in item]
        if missing:
            raise ValueError(f"manifest[{index}] missing {missing}")
        rows.append(
            {
                "local_file": str(item["local_file"]),
                "bronze_folder": str(item["bronze_folder"]),
                "bronze_file": str(item["bronze_file"]),
                "relative_url": str(item.get("relative_url", "")),
            }
        )
    return rows


def land_bronze(source_dir: Path, lake: Path, items: list[dict[str, str]]) -> list[Path]:
    written: list[Path] = []
    for item in items:
        src = Path(source_dir) / item["local_file"]
        if not src.is_file():
            raise FileNotFoundError(f"source CSV missing: {src}")
        dest = bronze_file(Path(lake), item["bronze_folder"], item["bronze_file"])
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(src, dest)
        LOGGER.info("bronze <- %s", dest)
        written.append(dest)
    return written


def run(source_dir: str, manifest_path: str, lake: str) -> dict[str, int | str]:
    items = load_manifest(Path(manifest_path))
    files = land_bronze(Path(source_dir), Path(lake), items)
    return {"files": len(files), "lake": lake}


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    args = parse_args(argv)
    stats = run(args.source, args.manifest, args.lake)
    print(f"ingest: {stats['files']} files -> {stats['lake']}/bronze")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
