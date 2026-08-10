# Databricks notebook source
# MAGIC %md
# MAGIC ### 04_generate_embeddings
# MAGIC Embeds every new row in `content_documents` (destination descriptions,
# MAGIC attraction blurbs, activity descriptions, user notes) using a Databricks
# MAGIC Foundation Model API embedding endpoint (`databricks-gte-large-en`, pay-
# MAGIC per-token, included in Free Edition). Plain Python — batches requests to
# MAGIC the endpoint and fans batches out with a `ThreadPoolExecutor`, then lands
# MAGIC vectors in the Unity Catalog `content_embeddings` Delta table used for
# MAGIC semantic retrieval by the agent (`app/agent/embeddings.py`).

# COMMAND ----------

# MAGIC %run ./00_common

# COMMAND ----------

from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone

docs = uc_query(f"SELECT * FROM {UC_CATALOG}.{UC_SCHEMA}.content_documents")
existing_ids = set(uc_query(f"SELECT content_id FROM {UC_CATALOG}.{UC_SCHEMA}.content_embeddings")["content_id"])

to_embed = docs[~docs["content_id"].isin(existing_ids)].reset_index(drop=True)
print(f"New documents needing embeddings: {len(to_embed)}")

if to_embed.empty:
    dbutils.notebook.exit(
        "Nothing new to embed. If content_embeddings is also empty, "
        "03_fetch_wikimedia_content staged no documents — re-run it first."
    )

# COMMAND ----------

BATCH_SIZE = 25


def embed_batch(batch_df):
    texts = batch_df["text"].fillna("").tolist()
    response = _w.serving_endpoints.query(name=EMBEDDING_ENDPOINT, input=texts)
    now = datetime.now(timezone.utc)
    rows = []
    for (_, doc), item in zip(batch_df.iterrows(), response.data):
        rows.append((
            doc["content_id"], doc["content_type"], doc["source_id"], doc["trip_id"],
            doc["text"], item.embedding, EMBEDDING_ENDPOINT, now,
        ))
    return rows


batches = [to_embed.iloc[i:i + BATCH_SIZE] for i in range(0, len(to_embed), BATCH_SIZE)]
embedded_rows = []
with ThreadPoolExecutor(max_workers=4) as pool:
    futures = [pool.submit(embed_batch, b) for b in batches]
    for future in as_completed(futures):
        embedded_rows.extend(future.result())

print(f"Embedded {len(embedded_rows)} documents")

# COMMAND ----------

uc_insert_embeddings(embedded_rows)
print("Embeddings written to content_embeddings.")
