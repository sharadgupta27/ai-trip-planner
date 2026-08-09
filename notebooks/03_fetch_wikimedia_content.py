# Databricks notebook source
# MAGIC %md
# MAGIC ### 03_fetch_wikimedia_content
# MAGIC Pulls **unstructured text** for each destination from the Wikimedia REST API:
# MAGIC a plain-language summary (for `destinations.description`) and nearby
# MAGIC attractions via geosearch. Writes destination descriptions back to Lakebase
# MAGIC and stages all text (destination + attraction blurbs) into the Unity
# MAGIC Catalog `content_documents` Delta table for the embeddings step next.

# COMMAND ----------

# MAGIC %run ./00_common

# COMMAND ----------

import requests
import hashlib
import pandas as pd
from pyspark.sql.functions import col
from datetime import datetime, timezone

WIKI_API = "https://en.wikipedia.org/w/api.php"

destinations = (
    read_table("destinations")
    .filter(col("latitude").isNotNull())
    .select("destination_id", "trip_id", "name", "latitude", "longitude")
    .toPandas()
)
print(f"Fetching Wikimedia content for {len(destinations)} destinations")

# COMMAND ----------


def content_id(content_type: str, source_id, extra: str = "") -> str:
    raw = f"{content_type}:{source_id}:{extra}"
    return hashlib.sha256(raw.encode()).hexdigest()[:32]


def fetch_summary(title: str):
    resp = requests.get(
        "https://en.wikipedia.org/api/rest_v1/page/summary/" + requests.utils.quote(title),
        timeout=10,
    )
    if resp.status_code != 200:
        return None
    data = resp.json()
    return {
        "extract": data.get("extract"),
        "url": data.get("content_urls", {}).get("desktop", {}).get("page"),
    }


def fetch_nearby_attractions(lat: float, lon: float, radius_m: int = 8000, limit: int = 6):
    resp = requests.get(
        WIKI_API,
        params={
            "action": "query",
            "list": "geosearch",
            "gscoord": f"{lat}|{lon}",
            "gsradius": radius_m,
            "gslimit": limit,
            "format": "json",
        },
        timeout=10,
    )
    resp.raise_for_status()
    return resp.json().get("query", {}).get("geosearch", [])


# COMMAND ----------

documents = []
dest_updates = []
now = datetime.now(timezone.utc)

for _, d in destinations.iterrows():
    summary = fetch_summary(d["name"])
    if summary and summary.get("extract"):
        dest_updates.append({
            "destination_id": d["destination_id"],
            "description": summary["extract"],
            "wikipedia_url": summary["url"],
        })
        documents.append({
            "content_id": content_id("destination_description", d["destination_id"]),
            "content_type": "destination_description",
            "source_id": d["destination_id"],
            "trip_id": d["trip_id"],
            "title": d["name"],
            "text": summary["extract"],
            "source_url": summary["url"],
            "fetched_at": now,
            "ingested_at": now,
        })

    for attraction in fetch_nearby_attractions(d["latitude"], d["longitude"]):
        attr_title = attraction["title"]
        attr_summary = fetch_summary(attr_title)
        if not attr_summary or not attr_summary.get("extract"):
            continue
        documents.append({
            "content_id": content_id("attraction", d["destination_id"], attr_title),
            "content_type": "attraction",
            "source_id": d["destination_id"],
            "trip_id": d["trip_id"],
            "title": attr_title,
            "text": attr_summary["extract"],
            "source_url": attr_summary["url"],
            "fetched_at": now,
            "ingested_at": now,
        })

print(f"Destination descriptions found: {len(dest_updates)}")
print(f"Total content documents (destinations + attractions): {len(documents)}")

# COMMAND ----------

for u in dest_updates:
    run_upsert(
        "UPDATE trip_planner.destinations SET description = %s, wikipedia_url = %s WHERE destination_id = %s",
        (u["description"], u["wikipedia_url"], u["destination_id"]),
    )

# COMMAND ----------

if documents:
    docs_df = spark.createDataFrame(pd.DataFrame(documents))
    docs_df.write.format("delta").mode("append").saveAsTable(
        f"{UC_CATALOG}.{UC_SCHEMA}.content_documents"
    )
    print(f"Appended {docs_df.count()} rows to {UC_CATALOG}.{UC_SCHEMA}.content_documents")
