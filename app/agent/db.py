"""Lakebase (Postgres) connection helper used by both the Streamlit UI and the
agent's tools.

Two auth modes, chosen by which environment variables are set:

1. **Password (default, and what works on Free Edition Autoscaling projects).**
   Set `LAKEBASE_URL` to a full connection URL for a native Postgres role:
   `postgresql://trip_app:...@<endpoint>:5432/databricks_postgres?sslmode=require`
   Store it as a Databricks secret and attach it to the app as a secret
   resource, or — if the app's own service principal owns the role — set it as
   a plain env var. Nothing expires.

2. **OAuth.** Leave `LAKEBASE_URL` unset and provide `LAKEBASE_HOST`,
   `LAKEBASE_DB`, `LAKEBASE_USER` plus either `LAKEBASE_ENDPOINT` (autoscaling
   projects) or `LAKEBASE_INSTANCE_NAME` (legacy provisioned instances). A
   short-lived token is minted via the Databricks SDK and cached until it's
   close to expiring, so there is no password to manage — but this requires the
   Postgres/Database credential API to be enabled for your workspace.
"""

import os
import time
import uuid
import psycopg2
from psycopg2.extras import RealDictCursor

LAKEBASE_URL = os.environ.get("LAKEBASE_URL", "").strip()

LAKEBASE_HOST = os.environ.get("LAKEBASE_HOST", "")
LAKEBASE_PORT = os.environ.get("LAKEBASE_PORT", "5432")
LAKEBASE_DB = os.environ.get("LAKEBASE_DB", "databricks_postgres")
LAKEBASE_USER = os.environ.get("LAKEBASE_USER", "")
LAKEBASE_ENDPOINT = os.environ.get("LAKEBASE_ENDPOINT", "")
LAKEBASE_INSTANCE_NAME = os.environ.get("LAKEBASE_INSTANCE_NAME", "")

if not LAKEBASE_URL and not LAKEBASE_HOST:
    raise RuntimeError(
        "Lakebase is not configured: set LAKEBASE_URL (password auth) or "
        "LAKEBASE_HOST + LAKEBASE_USER + LAKEBASE_ENDPOINT/LAKEBASE_INSTANCE_NAME "
        "(OAuth auth) in app.yaml. See Instructions.md Step 9."
    )

_token_cache = {"token": None, "minted_at": 0.0}
_TOKEN_TTL_SECONDS = 45 * 60  # refresh well before the ~1hr expiry
_w = None


def _workspace_client():
    global _w
    if _w is None:
        from databricks.sdk import WorkspaceClient

        _w = WorkspaceClient()
    return _w


def _lakebase_token() -> str:
    if _token_cache["token"] is None or (time.time() - _token_cache["minted_at"]) > _TOKEN_TTL_SECONDS:
        w = _workspace_client()
        request_id = str(uuid.uuid4())
        if LAKEBASE_ENDPOINT:
            cred = w.postgres.generate_database_credential(
                request_id=request_id, endpoint=LAKEBASE_ENDPOINT
            )
        else:
            cred = w.database.generate_database_credential(
                request_id=request_id, instance_names=[LAKEBASE_INSTANCE_NAME]
            )
        _token_cache["token"] = cred.token
        _token_cache["minted_at"] = time.time()
    return _token_cache["token"]


def _connect():
    if LAKEBASE_URL:
        return psycopg2.connect(LAKEBASE_URL)
    return psycopg2.connect(
        host=LAKEBASE_HOST,
        port=LAKEBASE_PORT,
        dbname=LAKEBASE_DB,
        user=LAKEBASE_USER,
        password=_lakebase_token(),
        sslmode="require",
    )


def query(sql: str, params: tuple = ()) -> list[dict]:
    """Run a SELECT and return rows as a list of dicts."""
    conn = _connect()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(sql, params)
            return cur.fetchall()
    finally:
        conn.close()


def execute(sql: str, params: tuple = ()) -> int:
    """Run an INSERT/UPDATE/DELETE. Returns affected row count."""
    conn = _connect()
    try:
        with conn.cursor() as cur:
            cur.execute(sql, params)
            conn.commit()
            return cur.rowcount
    finally:
        conn.close()


def execute_returning(sql: str, params: tuple = ()) -> dict:
    """Run an INSERT/UPDATE with a RETURNING clause; returns the first row."""
    conn = _connect()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(sql, params)
            row = cur.fetchone()
            conn.commit()
            return row
    finally:
        conn.close()
