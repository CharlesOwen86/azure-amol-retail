from __future__ import annotations

import json
from pathlib import Path

from spark.adf_arm import dataset_docs, linked_service_docs, pipeline_doc, walk_activities
from spark.ingest import load_manifest


def test_manifest_is_lookup_array(manifest_path: Path) -> None:
    items = load_manifest(manifest_path)
    assert len(items) == 5
    folders = {item["bronze_folder"] for item in items}
    assert folders == {"categories", "products", "sales", "stores", "warranty"}
    for item in items:
        assert item["relative_url"].endswith(item["local_file"])
        assert item["bronze_file"] == item["local_file"]


def test_pipeline_lookup_foreach_copy() -> None:
    pipeline = pipeline_doc()
    activities = walk_activities(pipeline)
    types = {activity["name"]: activity["type"] for activity in activities}
    assert types["LookupIngestManifest"] == "Lookup"
    assert types["ForEachSourceFile"] == "ForEach"
    assert types["CopyGithubCsvToBronze"] == "Copy"
    lookup = next(activity for activity in activities if activity["name"] == "LookupIngestManifest")
    assert lookup["typeProperties"]["firstRowOnly"] is False
    foreach = next(activity for activity in activities if activity["name"] == "ForEachSourceFile")
    items = foreach["typeProperties"]["items"]["value"]
    assert "LookupIngestManifest" in items
    assert "output.value" in items
    copy = next(activity for activity in activities if activity["name"] == "CopyGithubCsvToBronze")
    assert copy["inputs"][0]["parameters"]["relativeUrl"]["value"] == "@item().relative_url"
    assert copy["outputs"][0]["parameters"]["bronzeFolder"]["value"] == "@item().bronze_folder"
    assert copy["outputs"][0]["parameters"]["bronzeFile"]["value"] == "@item().bronze_file"


def test_http_is_anonymous_and_adls_has_no_keys() -> None:
    linked = linked_service_docs()
    http = linked["ls_http_github"]
    assert http["properties"]["typeProperties"]["authenticationType"] == "Anonymous"
    adls = json.dumps(linked["ls_adls_gen2"])
    assert "AccountKey" not in adls
    assert "servicePrincipalCredential" not in adls
    datasets = dataset_docs()
    assert datasets["ds_http_csv"]["properties"]["type"] == "DelimitedText"
    assert datasets["ds_bronze_csv"]["properties"]["typeProperties"]["location"]["fileSystem"] == "bronze"
    assert datasets["ds_ingest_manifest"]["properties"]["type"] == "Json"
