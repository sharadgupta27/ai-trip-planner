# Databricks notebook source
# MAGIC %md
# MAGIC ### 04_generate_embeddings
# MAGIC Embeds every new row in `content_documents` (destination descriptions,
# MAGIC attraction blurbs, activity descriptions, user notes) using a Databricks
# MAGIC Foundation Model API embedding endpoint (`databricks-gte-large-en`, pay-
# MAGIC per-token, included in Free Edition). Runs as a Spark `mapInPandas` job so
# MAGIC embedding calls are parallelized across executors, and lands vectors in
# MAGIC the Unity Catalog `content_embeddings` Delta table used for semantic
# MAGIC retrieval by the agent (`app/agent/embeddings.py`).

# COMMAND ----------

# MAGIC %run ./00_common

# COMMAND ----------

from pyspark.sql.functions import col
from pyspark.sql.types import StructType, StructField, StringType, LongType, ArrayType, FloatType, TimestampType
import pandas as pd

docs = spark.table(f"{UC_CATALOG}.{UC_SCHEMA}.content_documents")
existing = spark.table(f"{UC_CATALOG}.{UC_SCHEMA}.content_embeddings").select("content_id")

to_embed = docs.join(existing, "content_id", "left_anti")
print(f"New documents needing embeddings: {to_embed.count()}")

# COMMAND ----------

embedding_schema = StructType([
    StructField("content_id", StringType()),
    StructField("content_type", StringType()),
    StructField("source_id", LongType()),
    StructField("trip_id", LongType()),
    StructField("text", StringType()),
    StructField("embedding", ArrayType(FloatType())),
    StructField("embedding_model", StringType()),
    StructField("created_at", TimestampType()),
])


def embed_partitions(pdf_iter):
    from databricks.sdk import WorkspaceClient
    import datetime

    w = WorkspaceClient()  # picks up auth automatically inside a Databricks notebook/job

    for pdf in pdf_iter:
        texts = pdf["text"].fillna("").tolist()
        if not texts:
            yield pdf.assign(embedding=None, embedding_model=None, created_at=None)
            continue

        # Foundation Model API embedding endpoints accept batched input.
        response = w.serving_endpoints.query(
            name=EMBEDDING_ENDPOINT,
            input=texts,
        )
        vectors = [item.embedding for item in response.data]

        out = pdf.copy()
        out["embedding"] = vectors
        out["embedding_model"] = EMBEDDING_ENDPOINT
        out["created_at"] = datetime.datetime.utcnow()
        yield out[["content_id", "content_type", "source_id", "trip_id", "text", "embedding", "embedding_model", "created_at"]]


embedded_df = (
    to_embed.select("content_id", "content_type", "source_id", "trip_id", "text")
    .repartition(8)
    .mapInPandas(embed_partitions, schema=embedding_schema)
)
embedded_df.cache()
print(f"Embedded {embedded_df.count()} documents")

# COMMAND ----------

embedded_df.write.format("delta").mode("append").saveAsTable(
    f"{UC_CATALOG}.{UC_SCHEMA}.content_embeddings"
)
print("Embeddings written to content_embeddings.")
