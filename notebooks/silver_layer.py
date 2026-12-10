# Databricks notebook source
# MAGIC %md
# MAGIC # Silver layer — Harbor Volt
# MAGIC
# MAGIC Paste this file into an Azure Databricks notebook after ADF has landed bronze CSVs.
# MAGIC Storage OAuth uses **secret scope names only**. Do not paste client secrets here.
# MAGIC
# MAGIC Widgets: `storage_account`, `secret_scope`.

# COMMAND ----------

storage_account = dbutils.widgets.get("storage_account")
secret_scope = dbutils.widgets.get("secret_scope")
host = f"{storage_account}.dfs.core.windows.net"

spark.conf.set(f"fs.azure.account.auth.type.{host}", "OAuth")
spark.conf.set(
    f"fs.azure.account.oauth.provider.type.{host}",
    "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider",
)
spark.conf.set(
    f"fs.azure.account.oauth2.client.id.{host}",
    dbutils.secrets.get(secret_scope, "sp-client-id"),
)
spark.conf.set(
    f"fs.azure.account.oauth2.client.secret.{host}",
    dbutils.secrets.get(secret_scope, "sp-client-secret"),
)
spark.conf.set(
    f"fs.azure.account.oauth2.client.endpoint.{host}",
    "https://login.microsoftonline.com/"
    + dbutils.secrets.get(secret_scope, "sp-tenant-id")
    + "/oauth2/token",
)

# COMMAND ----------

# MAGIC %md
# MAGIC Run the same PySpark job that lives in `spark/job.py` (upload the package or paste transforms).
# MAGIC Local equivalent without Databricks: `python -m spark.local_run`.

# COMMAND ----------

from spark.cli import parse_args
from spark.ingest import load_manifest
from spark.job import transform_all
from spark.paths import MANIFEST_PATH, REPO_ROOT

args = parse_args(
    [
        "--lake",
        str(REPO_ROOT / "data" / "lake"),
        "--manifest",
        str(MANIFEST_PATH),
        "--adls-account",
        storage_account,
    ]
)
counts = transform_all(spark, REPO_ROOT / "data" / "lake", storage_account, load_manifest(MANIFEST_PATH))
display(counts)
