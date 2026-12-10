"""Read committed ADF JSON (Git-mode factory fragments). No Azure SDK."""

from __future__ import annotations

import json
from pathlib import Path

from spark.paths import ADF_DIR


def load_json(path: Path) -> dict:
    payload = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(payload, dict):
        raise ValueError(f"{path.name} must be a JSON object")
    return payload


def pipeline_doc() -> dict:
    return load_json(ADF_DIR / "pipeline" / "pl_github_to_bronze.json")


def dataset_docs() -> dict[str, dict]:
    folder = ADF_DIR / "dataset"
    return {path.stem: load_json(path) for path in sorted(folder.glob("*.json"))}


def linked_service_docs() -> dict[str, dict]:
    folder = ADF_DIR / "linkedService"
    return {path.stem: load_json(path) for path in sorted(folder.glob("*.json"))}


def walk_activities(node: dict) -> list[dict]:
    found: list[dict] = []
    buckets: list[list] = []
    properties = node.get("properties")
    if isinstance(properties, dict) and isinstance(properties.get("activities"), list):
        buckets.append(properties["activities"])
    type_properties = node.get("typeProperties")
    if isinstance(type_properties, dict) and isinstance(type_properties.get("activities"), list):
        buckets.append(type_properties["activities"])
    for activities in buckets:
        for activity in activities:
            if isinstance(activity, dict):
                found.append(activity)
                found.extend(walk_activities(activity))
    return found
