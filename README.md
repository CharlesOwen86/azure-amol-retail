# Harbor Volt retail lake (Azure Data Factory + ADLS + Databricks)

Metadata-driven **GitHub HTTP → Azure Data Factory → ADLS Gen2 bronze CSV → Databricks PySpark → silver parquet** for a fictional electronics retailer. Five entities: **Categories, Products, Sales, Stores, Warranty**.

This repository recreates the architecture from Tech with Amol’s [End-to-End Azure Data Engineering Project](https://www.youtube.com/watch?v=1EVthQyn5GU) (~1h44). Syllabus coverage: resource group and ADLS Gen2 (hierarchical namespace), ADF Lookup / ForEach / Copy, bronze/silver (gold container reserved), Entra app + Databricks OAuth to ADLS, PySpark cleaning, parquet. It is **original code**, not a copy of [anarwade149/Azure-Data-Engineering-Project](https://github.com/anarwade149/Azure-Data-Engineering-Project).

Sibling of the CodeWithYu AWS folders under `C:\Users\thoma\OneDrive\Documents\data-projects`. Do not mix the trees.

## Architecture

```mermaid
flowchart LR
  subgraph Source["Sample CSVs"]
    GH[data/source<br/>categories products sales stores warranty]
    MAN[data/control/ingest_manifest.json]
  end

  subgraph ADF["Azure Data Factory"]
    LU[Lookup firstRowOnly false]
    FE[ForEach output.value]
    CP[Copy HTTP CSV]
  end

  subgraph Lake["ADLS Gen2"]
    B[bronze / entity / file.csv]
    S[silver / entity parquet]
    G[gold reserved]
  end

  subgraph DBX["Databricks"]
    SP[PySpark silver transforms]
  end

  subgraph Local["This Windows PC — no Azure"]
    IN[python -m spark.ingest]
    PD[python -m spark.local_run]
    PT[pytest + ruff]
  end

  GH --> LU
  MAN --> LU
  LU --> FE
  FE --> CP
  CP --> B
  B --> SP
  SP --> S
  GH --> IN
  MAN --> IN
  IN --> PD
  PD --> PT
```

## Silver rules (pandas and PySpark)

| Entity | Bronze quirks | Silver |
| --- | --- | --- |
| Categories | duplicate `CAT-01`, null id, padded name | drop null/blank `category_id`, drop duplicate ids, `trim(category_name)` |
| Products | mixed-case headers | rename to snake_case, `to_date(launch_date)`, price as decimal(10,2) |
| Stores | mixed-case headers, duplicate store | rename, drop duplicate `store_id` |
| Sales | `dd-MM-yyyy` dates, qty 0 / negative, duplicate `sale_id` | parse date, `quantity > 0`, drop duplicate ids, inner join products for `price`, `total_amount`, `sales_year`, `sales_month` |
| Warranty | mixed-case status | parse `claim_date`, `upper(repair_status)` |

## How to run locally without Azure

Unit tests and the parquet demo need only Python 3.11 (3.10 works on this machine). **No ADF, Databricks, keys, or Java.**

```powershell
cd C:\Users\thoma\OneDrive\Documents\data-projects\azure-amol-retail
python -m venv .venv
.\.venv\Scripts\activate
python -m pip install -r requirements-dev.txt
copy .env.example .env
python -m pytest
python -m spark.local_run
```

That copies the five CSVs into `data/lake/bronze/<entity>/` and writes `data/lake/silver/<entity>/part-00000.parquet`.

Optional PySpark on the same bronze files (needs a JDK Spark accepts, typically 8/11/17):

```powershell
python -m pip install pyspark==3.5.3
python -m spark.ingest
python -m spark.job --master local[*]
```

## Azure (optional)

1. Resource group, storage account with **hierarchical namespace**, containers `bronze`, `silver`, `gold`, `parameters`.
2. Data Factory: import JSON under `adf/` (see `adf/README.md`). Upload `data/control/ingest_manifest.json` to `parameters`. Debug `pl_github_to_bronze`.
3. Databricks: single-node cluster, auto-terminate. Register an Entra ID app, grant **Storage Blob Data Contributor**, store client id / tenant / secret in a **secret scope**. Open `notebooks/silver_layer.py` and set widgets. Never commit secret values.
4. Gold / Synapse / Power BI are out of scope (same as the video).

HTTP Copy uses Anonymous access to public GitHub raw URLs. After you publish this repo, the `relative_url` values in the manifest match `CharlesOwen86/azure-amol-retail`. Until then, `python -m spark.ingest` uses `local_file` from `data/source`.

## Layout

| Path | Role |
| --- | --- |
| `data/source/` | Harbor Volt sample CSVs (committed) |
| `data/control/ingest_manifest.json` | Lookup array |
| `adf/` | Factory linked services, datasets, pipeline |
| `spark/transforms.py` | pandas silver (tests) |
| `spark/job.py` | PySpark silver |
| `notebooks/silver_layer.py` | Databricks OAuth + job |

MIT licensed. GitHub Actions: Ruff + pytest + secret scan on Python 3.11.
