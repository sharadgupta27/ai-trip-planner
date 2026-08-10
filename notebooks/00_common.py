# Databricks notebook source
# MAGIC %md
# MAGIC ### 00_common
# MAGIC Shared helpers imported by every pipeline notebook with `%run ./00_common`.
# MAGIC Plain Python throughout — no PySpark. Lakebase (Postgres) is reached with
# MAGIC `psycopg2`, Unity Catalog Delta tables are reached with the Databricks SQL
# MAGIC connector against a small serverless SQL warehouse.
# MAGIC
# MAGIC **Auth:** two supported modes, set by `LAKEBASE_AUTH` below.
# MAGIC * `"password"` (default, works on Free Edition Autoscaling projects) — a
# MAGIC   native Postgres role with a static password. You paste one connection
# MAGIC   URL and nothing expires.
# MAGIC * `"oauth"` — a short-lived token minted per connection by the Databricks
# MAGIC   SDK for your own identity. Nothing to store, but it needs the Database
# MAGIC   Instances/Postgres API to be enabled for your workspace.
# MAGIC
# MAGIC See Instructions.md Step 2 for how to tell which one your workspace gives you.

# COMMAND ----------

# MAGIC %pip install --quiet psycopg2-binary "databricks-sql-connector>=3.4.0" "databricks-sdk>=0.57.0"
# MAGIC dbutils.library.restartPython()

# COMMAND ----------

# ============================ EDIT THESE ============================
# Copy from the web UI — see Instructions.md Steps 1–3. None are secrets
# except LAKEBASE_URL, which contains a password.

LAKEBASE_AUTH = "password"  # "password" (recommended) or "oauth"

# --- if LAKEBASE_AUTH == "password" (Step 1) -----------------------
# Lakebase UI > your branch > Connect > pick the native-role option.
# Must end in ?sslmode=require.
LAKEBASE_URL = "postgresql://trip_app:CHANGE-ME@<endpoint>.database.<region>.databricks.com:5432/databricks_postgres?sslmode=require"

# --- if LAKEBASE_AUTH == "oauth" (Step 1, alternative) -------------
LAKEBASE_HOST = "<endpoint>.database.<region>.cloud.databricks.com"
LAKEBASE_PORT = "5432"
LAKEBASE_DB = "databricks_postgres"
LAKEBASE_USER = "<your-databricks-email>"
# Legacy provisioned instances: the instance name, e.g. "trip-planner-db".
LAKEBASE_INSTANCE_NAME = "trip-planner-db"
# Autoscaling projects: "projects/<id>/branches/<id>/endpoints/<id>", from the
# Connect panel. Leave "" to use LAKEBASE_INSTANCE_NAME instead.
LAKEBASE_ENDPOINT = ""

# --- Unity Catalog side (Steps 3–4) --------------------------------
DATABRICKS_SQL_HTTP_PATH = "<sql-warehouse-http-path>"  # SQL Warehouses > your warehouse > Connection details
UC_CATALOG = "trip_planner_catalog"
UC_SCHEMA = "trip_planner"

EMBEDDING_ENDPOINT = "databricks-gte-large-en"  # Foundation Model API embedding endpoint

# Wikimedia's API policy requires a descriptive User-Agent with a contact.
# Generic "python-requests/..." is answered with 403.
WIKI_USER_AGENT = "ai-trip-planner/1.0 (https://example.com; you@example.com)"
# ====================================================================

# COMMAND ----------

import math

import numpy as np
import pandas as pd
import psycopg2
import psycopg2.extensions
from psycopg2.extras import RealDictCursor, execute_values
from databricks import sql as dbsql
from databricks.sdk import WorkspaceClient

_w = WorkspaceClient()

# psycopg2 has no adapter for numpy scalars, and every value that comes out of
# a pandas DataFrame is one — `destination_id` is a numpy.int64, not an int.
# Without these three lines every parameterized write in notebooks 01–03 dies
# with "can't adapt type 'numpy.int64'".
def _adapt_np_int(value):
    return psycopg2.extensions.AsIs(int(value))


def _adapt_np_float(value):
    # NaN has to become NULL, not the bare literal `nan`, which Postgres reads
    # as an identifier and rejects.
    return psycopg2.extensions.AsIs("NULL" if math.isnan(float(value)) else repr(float(value)))


def _adapt_np_bool(value):
    return psycopg2.extensions.AsIs("TRUE" if bool(value) else "FALSE")


for _np_type in (np.int8, np.int16, np.int32, np.int64):
    psycopg2.extensions.register_adapter(_np_type, _adapt_np_int)
for _np_type in (np.float16, np.float32, np.float64):
    psycopg2.extensions.register_adapter(_np_type, _adapt_np_float)
psycopg2.extensions.register_adapter(np.bool_, _adapt_np_bool)


def to_py(value):
    """numpy/pandas scalar -> plain Python, NaN/NaT -> None.

    The Databricks SQL connector's native `?` parameters reject numpy types
    outright ("could not infer the type of the provided parameter"), so every
    value bound in `uc_insert_many`/`uc_insert_embeddings` goes through here.
    """
    if value is None or value is pd.NaT:
        return None
    if isinstance(value, np.generic):
        value = value.item()
    if isinstance(value, float) and math.isnan(value):
        return None
    return value


# ---------------------------------------------------------------------------
# Lakebase (Postgres) — OLTP tables
# ---------------------------------------------------------------------------


def _oauth_token() -> str:
    import uuid

    request_id = str(uuid.uuid4())
    # Autoscaling projects (everything created since March 2026) use the
    # postgres API with an endpoint resource path; older provisioned instances
    # use the database API with an instance name. Try whichever is configured,
    # then fall back to the other so this works on both.
    if LAKEBASE_ENDPOINT:
        return _w.postgres.generate_database_credential(
            request_id=request_id, endpoint=LAKEBASE_ENDPOINT
        ).token
    return _w.database.generate_database_credential(
        request_id=request_id, instance_names=[LAKEBASE_INSTANCE_NAME]
    ).token


def _pg_connection():
    if LAKEBASE_AUTH == "password":
        return psycopg2.connect(LAKEBASE_URL)
    return psycopg2.connect(
        host=LAKEBASE_HOST,
        port=LAKEBASE_PORT,
        dbname=LAKEBASE_DB,
        user=LAKEBASE_USER,
        password=_oauth_token(),
        sslmode="require",
    )


def read_table(table_name: str, where: str = "") -> pd.DataFrame:
    """Read a Lakebase Postgres table into a pandas DataFrame.

    Always returns a DataFrame with the table's real columns, even when no rows
    match — `pd.DataFrame([])` would have no columns at all and every caller
    that does `df["trip_id"]` would KeyError on an empty result.
    """
    conn = _pg_connection()
    try:
        sql = f"SELECT * FROM trip_planner.{table_name}"
        if where:
            sql += f" WHERE {where}"
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(sql)
            rows = cur.fetchall()
            columns = [c.name for c in cur.description]
        return pd.DataFrame(rows, columns=columns)
    finally:
        conn.close()


def run_upsert(sql_text: str, params: tuple = ()):
    """Run a single parameterized INSERT/UPDATE against Lakebase."""
    conn = _pg_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(sql_text, params)
        conn.commit()
    finally:
        conn.close()


def run_many(sql_template: str, rows: list[tuple]):
    """Batch-execute an INSERT/UPDATE template against Lakebase (uses
    psycopg2.extras.execute_values for a single round trip)."""
    if not rows:
        return
    conn = _pg_connection()
    try:
        with conn.cursor() as cur:
            execute_values(cur, sql_template, rows, page_size=500)
        conn.commit()
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# Unity Catalog (Delta tables) — unstructured content + embeddings
# ---------------------------------------------------------------------------


def _uc_connection():
    return dbsql.connect(
        server_hostname=_w.config.host.replace("https://", "").replace("http://", ""),
        http_path=DATABRICKS_SQL_HTTP_PATH,
        credentials_provider=lambda: _w.config.authenticate,
    )


def uc_query(sql_text: str) -> pd.DataFrame:
    """Run a SELECT against a Unity Catalog Delta table and return a pandas DataFrame."""
    with _uc_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(sql_text)
            cols = [c[0] for c in cur.description]
            return pd.DataFrame(cur.fetchall(), columns=cols)


def uc_insert_many(table: str, columns: list[str], rows: list[tuple]):
    """Batch-insert rows into a Unity Catalog Delta table.

    `?` markers, not `%s`: connector 3.x uses native server-side parameters and
    silently leaves pyformat markers in the SQL text, which then fails to parse.
    """
    if not rows:
        return
    placeholders = ", ".join(["?"] * len(columns))
    sql_text = f"INSERT INTO {UC_CATALOG}.{UC_SCHEMA}.{table} ({', '.join(columns)}) VALUES ({placeholders})"
    clean = [tuple(to_py(v) for v in row) for row in rows]
    with _uc_connection() as conn:
        with conn.cursor() as cur:
            cur.executemany(sql_text, clean)


def uc_insert_embeddings(rows: list[tuple]):
    """Insert (content_id, content_type, source_id, trip_id, text, embedding,
    embedding_model, created_at) rows into content_embeddings. The Databricks
    SQL connector's `?` placeholders don't bind ARRAY<FLOAT> parameters
    reliably, so the embedding vector is inlined as a numeric `array(...)`
    SQL literal (safe — every value is a float we generated ourselves, never
    user input) while every other column stays parameterized."""
    if not rows:
        return
    with _uc_connection() as conn:
        with conn.cursor() as cur:
            for content_id, content_type, source_id, trip_id, text, embedding, model, created_at in rows:
                array_literal = "array(" + ",".join(repr(float(v)) for v in embedding) + ")"
                cur.execute(
                    f"""
                    INSERT INTO {UC_CATALOG}.{UC_SCHEMA}.content_embeddings
                        (content_id, content_type, source_id, trip_id, text, embedding, embedding_model, created_at)
                    VALUES (?, ?, ?, ?, ?, {array_literal}, ?, ?)
                    """,
                    tuple(to_py(v) for v in (content_id, content_type, source_id, trip_id, text, model, created_at)),
                )


# COMMAND ----------

# MAGIC %md
# MAGIC #### Smoke test
# MAGIC Uncomment and run this cell **once**, by itself, after filling in the
# MAGIC constants above. It exercises both connections — Lakebase and the SQL
# MAGIC warehouse — so if it prints two destinations and a count, Step 7 will
# MAGIC almost certainly work. Leave it commented out afterwards: notebooks
# MAGIC 01–04 pull this file in with `%run`, so anything live here runs four
# MAGIC more times per pipeline pass.

# COMMAND ----------

# print(read_table("destinations")[["destination_id", "name", "latitude"]])
# print(uc_query(f"SELECT COUNT(*) AS n FROM {UC_CATALOG}.{UC_SCHEMA}.content_documents"))
