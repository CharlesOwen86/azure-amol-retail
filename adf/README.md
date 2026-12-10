# Azure Data Factory JSON

Git-mode factory fragments for **Harbor Volt**. Import the `adf/` folder into an ADF Git repository (or paste each JSON in Studio). Nothing here stores keys.

## Linked services

| File | Role |
| --- | --- |
| `linkedService/ls_http_github.json` | HTTP to `https://raw.githubusercontent.com`, **Anonymous** |
| `linkedService/ls_adls_gen2.json` | ADLS Gen2 URL from `storageAccountName` parameter |

Grant the Data Factory managed identity **Storage Blob Data Contributor** on the storage account (video uses an Entra app for Databricks; ADF can use its own identity).

## Datasets

| File | Role |
| --- | --- |
| `dataset/ds_http_csv.json` | Parameter `relativeUrl` on the HTTP CSV |
| `dataset/ds_bronze_csv.json` | Parameters `bronzeFolder` + `bronzeFile` in container `bronze` |
| `dataset/ds_ingest_manifest.json` | JSON array in container `parameters` |

Upload `data/control/ingest_manifest.json` to container **parameters**.

## Pipeline

`pipeline/pl_github_to_bronze.json`

1. **LookupIngestManifest** — `firstRowOnly: false`
2. **ForEachSourceFile** — `@activity('LookupIngestManifest').output.value`
3. **CopyGithubCsvToBronze** (inside the loop) — `@item().relative_url` / `bronze_folder` / `bronze_file`

Create ADLS containers `bronze`, `silver`, `gold`, and `parameters`. Gold stays empty in this tutorial (serving/Synapse/Power BI are out of scope).

## Local stand-in

```powershell
python -m spark.ingest
```

copies `data/source/*.csv` into `data/lake/bronze/<folder>/` using the same manifest the Lookup would return.
