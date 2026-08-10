"""Semantic retrieval over the Unity Catalog content_embeddings Delta table.

Free Edition doesn't ship Mosaic AI Vector Search enabled by default, so
retrieval here is a plain cosine-similarity scan done in Python via the
Databricks SQL connector — fine at this project's scale (a few thousand
embedded documents per user). Swap in a real Vector Search index later
(see sql/03_unity_catalog_setup.sql) without changing the tool signature.

No token/secret needed: both the Foundation Model API call and the SQL
warehouse connection authenticate as the Databricks App's own identity via
the Databricks SDK's default auth.
"""

import os
import numpy as np
from databricks import sql as dbsql
from databricks.sdk import WorkspaceClient

UC_CATALOG = os.environ.get("UC_CATALOG", "trip_planner_catalog")
UC_SCHEMA = os.environ.get("UC_SCHEMA", "trip_planner")
EMBEDDING_ENDPOINT = os.environ.get("EMBEDDING_ENDPOINT", "databricks-gte-large-en")

_ws_client = None


def _workspace_client() -> WorkspaceClient:
    global _ws_client
    if _ws_client is None:
        _ws_client = WorkspaceClient()
    return _ws_client


def _sql_connection():
    w = _workspace_client()
    return dbsql.connect(
        server_hostname=w.config.host.replace("https://", "").replace("http://", ""),
        http_path=os.environ["DATABRICKS_SQL_HTTP_PATH"],
        credentials_provider=lambda: w.config.authenticate,
    )


def embed_query(text: str) -> np.ndarray:
    response = _workspace_client().serving_endpoints.query(
        name=EMBEDDING_ENDPOINT, input=[text]
    )
    return np.array(response.data[0].embedding, dtype=np.float32)


def semantic_search(query_text: str, trip_id: int | None = None, top_k: int = 5) -> list[dict]:
    """Return the top_k most semantically similar content documents for a
    trip (or globally if trip_id is None) using cosine similarity."""
    query_vec = embed_query(query_text)

    with _sql_connection() as conn:
        with conn.cursor() as cur:
            if trip_id is not None:
                # `?`, not `%s`: connector 3.x sends native server-side
                # parameters and leaves pyformat markers in the SQL text, which
                # then fails to parse.
                cur.execute(
                    f"SELECT content_id, content_type, source_id, trip_id, text, embedding "
                    f"FROM {UC_CATALOG}.{UC_SCHEMA}.content_embeddings WHERE trip_id = ?",
                    [int(trip_id)],
                )
            else:
                cur.execute(
                    f"SELECT content_id, content_type, source_id, trip_id, text, embedding "
                    f"FROM {UC_CATALOG}.{UC_SCHEMA}.content_embeddings"
                )
            rows = cur.fetchall()

    if not rows:
        return []

    matrix = np.array([r.embedding for r in rows], dtype=np.float32)
    query_norm = query_vec / (np.linalg.norm(query_vec) + 1e-8)
    matrix_norm = matrix / (np.linalg.norm(matrix, axis=1, keepdims=True) + 1e-8)
    scores = matrix_norm @ query_norm

    top_idx = np.argsort(-scores)[:top_k]
    return [
        {
            "content_id": rows[i].content_id,
            "content_type": rows[i].content_type,
            "source_id": rows[i].source_id,
            "text": rows[i].text,
            "score": float(scores[i]),
        }
        for i in top_idx
    ]
