"""Lakebase (Postgres) connection helper used by both the Streamlit UI and the
agent's tools.

No stored password: Databricks Apps run with their own identity already
authenticated, so we mint a short-lived OAuth token for the Lakebase
Postgres role via the Databricks SDK and reuse it until it's close to
expiring (~1 hour lifetime), instead of managing a secret scope.
"""

import os
import time
import uuid
import psycopg2
from psycopg2.extras import RealDictCursor
from databricks.sdk import WorkspaceClient

LAKEBASE_INSTANCE_NAME = os.environ["LAKEBASE_INSTANCE_NAME"]
LAKEBASE_HOST = os.environ["LAKEBASE_HOST"]
LAKEBASE_PORT = os.environ.get("LAKEBASE_PORT", "5432")
LAKEBASE_DB = os.environ["LAKEBASE_DB"]
LAKEBASE_USER = os.environ["LAKEBASE_USER"]

_w = WorkspaceClient()
_token_cache = {"token": None, "minted_at": 0.0}
_TOKEN_TTL_SECONDS = 45 * 60  # refresh well before the ~1hr expiry


def _lakebase_token() -> str:
    if _token_cache["token"] is None or (time.time() - _token_cache["minted_at"]) > _TOKEN_TTL_SECONDS:
        cred = _w.database.generate_database_credential(
            request_id=str(uuid.uuid4()), instance_names=[LAKEBASE_INSTANCE_NAME]
        )
        _token_cache["token"] = cred.token
        _token_cache["minted_at"] = time.time()
    return _token_cache["token"]


def _connect():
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
