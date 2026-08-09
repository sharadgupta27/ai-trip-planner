# Databricks notebook source
# MAGIC %md
# MAGIC ### 00_common
# MAGIC Shared helpers imported by every pipeline notebook with `%run ./00_common`.
# MAGIC
# MAGIC No secret scope, no CLI, no stored password: Lakebase authenticates with a
# MAGIC short-lived OAuth token minted on the fly via the Databricks SDK
# MAGIC (`w.database.generate_database_credential`), using whichever identity is
# MAGIC running this notebook. Just edit the constants below (from the Lakebase
# MAGIC instance's **Connect** panel in the web UI) — none of them are secrets.

# COMMAND ----------

# EDIT THESE — copy from your Lakebase instance's "Connect" panel in the web UI
# (Compute > Lakebase > trip-planner-db > Connection details)
LAKEBASE_INSTANCE_NAME = "trip-planner-db"
LAKEBASE_HOST = "<instance>.database.cloud.databricks.com"
LAKEBASE_PORT = "5432"
LAKEBASE_DB = "databricks_postgres"
LAKEBASE_USER = "<your-databricks-email-or-app-service-principal-id>"

UC_CATALOG = "trip_planner_catalog"
UC_SCHEMA = "trip_planner"

EMBEDDING_ENDPOINT = "databricks-gte-large-en"  # Foundation Model API embedding endpoint

# COMMAND ----------

from databricks.sdk import WorkspaceClient
import uuid

_w = WorkspaceClient()


def _lakebase_token() -> str:
    """Mint a fresh short-lived OAuth token for the Lakebase Postgres role
    tied to the identity running this notebook. Valid ~1 hour; called fresh
    for every connection below so it never goes stale mid-pipeline-run."""
    cred = _w.database.generate_database_credential(
        request_id=str(uuid.uuid4()), instance_names=[LAKEBASE_INSTANCE_NAME]
    )
    return cred.token


JDBC_URL = (
    f"jdbc:postgresql://{LAKEBASE_HOST}:{LAKEBASE_PORT}/{LAKEBASE_DB}"
    f"?sslmode=require&currentSchema=trip_planner"
)


def _jdbc_props() -> dict:
    return {"user": LAKEBASE_USER, "password": _lakebase_token(), "driver": "org.postgresql.Driver"}

# COMMAND ----------


def read_table(table_name: str):
    """Read a Lakebase Postgres table into a Spark DataFrame via JDBC."""
    return (
        spark.read.format("jdbc")
        .option("url", JDBC_URL)
        .option("dbtable", f"trip_planner.{table_name}")
        .options(**_jdbc_props())
        .load()
    )


def write_table(df, table_name: str, mode: str = "append"):
    """Write a Spark DataFrame back into a Lakebase Postgres table via JDBC."""
    (
        df.write.format("jdbc")
        .option("url", JDBC_URL)
        .option("dbtable", f"trip_planner.{table_name}")
        .options(**_jdbc_props())
        .mode(mode)
        .save()
    )


def run_upsert(sql_text: str, params: tuple = ()):
    """Run a single parameterized statement (INSERT/UPDATE/UPSERT) directly
    against Lakebase via psycopg2 — used for small, row-level writes where a
    full Spark JDBC write is overkill (e.g. patching one geocoded row)."""
    import psycopg2

    conn = psycopg2.connect(
        host=LAKEBASE_HOST,
        port=LAKEBASE_PORT,
        dbname=LAKEBASE_DB,
        user=LAKEBASE_USER,
        password=_lakebase_token(),
        sslmode="require",
    )
    try:
        with conn.cursor() as cur:
            cur.execute(sql_text, params)
        conn.commit()
    finally:
        conn.close()
