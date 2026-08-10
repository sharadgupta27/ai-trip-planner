# Databricks notebook source
# MAGIC %md
# MAGIC ### 03_fetch_wikimedia_content
# MAGIC Pulls **unstructured text** for each destination from the Wikimedia REST API:
# MAGIC a plain-language summary (for `destinations.description`) and nearby
# MAGIC attractions via geosearch. Writes destination descriptions back to Lakebase
# MAGIC and stages all text (destination + attraction blurbs) into the Unity
# MAGIC Catalog `content_documents` Delta table for the embeddings step next.
# MAGIC Plain Python — no PySpark.

# COMMAND ----------

# MAGIC %run ./00_common

# COMMAND ----------

import requests
import hashlib
from datetime import datetime, timezone

WIKI_API = "https://en.wikipedia.org/w/api.php"

# Wikimedia's User-Agent policy: requests identifying only as
# "python-requests/2.x" are answered with 403. WIKI_USER_AGENT is set in
# 00_common — put a real contact address in it.
_wiki = requests.Session()
_wiki.headers.update({"User-Agent": WIKI_USER_AGENT})

destinations = read_table("destinations", where="latitude IS NOT NULL")
print(f"Fetching Wikimedia content for {len(destinations)} destinations")

if destinations.empty:
    dbutils.notebook.exit(
        "No geocoded destinations — run 01_geocode_destinations first."
    )

# COMMAND ----------


def content_id(content_type: str, source_id, extra: str = "") -> str:
    raw = f"{content_type}:{source_id}:{extra}"
    return hashlib.sha256(raw.encode()).hexdigest()[:32]


def fetch_summary(title: str):
    resp = _wiki.get(
        "https://en.wikipedia.org/api/rest_v1/page/summary/" + requests.utils.quote(title, safe=""),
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
    resp = _wiki.get(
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

# MAGIC %md
# MAGIC Also stage **activity requirements** and **user notes** for embedding, so
# MAGIC `search_trip_content` can answer "what can I do here if it's raining?" —
# MAGIC not just questions about places. Activity text is written out in prose
# MAGIC (including the weather thresholds) so the embedding captures the
# MAGIC conditions each activity needs, not just its name.

# COMMAND ----------

trip_by_destination = dict(zip(destinations["destination_id"], destinations["trip_id"]))


def describe_activity(a) -> str:
    parts = [f"{a['name']}."]
    if a.get("category"):
        parts.append(f"Category: {a['category']}.")
    parts.append("Outdoor activity." if a["is_outdoor"] else "Indoor activity.")
    if a.get("description"):
        parts.append(a["description"])

    limits = []
    if pd.notna(a.get("min_temp_c")) and pd.notna(a.get("max_temp_c")):
        limits.append(f"works between {a['min_temp_c']}°C and {a['max_temp_c']}°C")
    if pd.notna(a.get("max_wind_kmh")):
        limits.append(f"needs wind under {a['max_wind_kmh']} km/h")
    if pd.notna(a.get("max_precip_prob_pct")):
        limits.append(f"needs precipitation probability under {a['max_precip_prob_pct']}%")
    if a.get("requires_good_air_quality"):
        limits.append("requires good air quality")
    if limits:
        parts.append("Conditions: " + "; ".join(limits) + ".")
    return " ".join(parts)


activities = read_table("activities")
if not activities.empty:
    for _, a in activities.iterrows():
        documents.append({
            "content_id": content_id("activity_description", a["activity_id"]),
            "content_type": "activity_description",
            "source_id": a["activity_id"],
            "trip_id": trip_by_destination.get(a["destination_id"]),
            "title": a["name"],
            "text": describe_activity(a),
            "source_url": None,
            "fetched_at": now,
            "ingested_at": now,
        })

itinerary = read_table("itinerary_items", where="notes IS NOT NULL AND notes <> ''")
if not itinerary.empty:
    for _, i in itinerary.iterrows():
        documents.append({
            "content_id": content_id("user_note", i["item_id"]),
            "content_type": "user_note",
            "source_id": i["item_id"],
            "trip_id": i["trip_id"],
            "title": f"Note for {i['day_date']}",
            "text": i["notes"],
            "source_url": None,
            "fetched_at": now,
            "ingested_at": now,
        })

print(f"Total content documents after activities + notes: {len(documents)}")

# COMMAND ----------

for u in dest_updates:
    run_upsert(
        "UPDATE trip_planner.destinations SET description = %s, wikipedia_url = %s WHERE destination_id = %s",
        (u["description"], u["wikipedia_url"], u["destination_id"]),
    )

# COMMAND ----------

DOC_COLUMNS = ["content_id", "content_type", "source_id", "trip_id", "title", "text", "source_url", "fetched_at", "ingested_at"]

# content_id is a deterministic hash, so skip anything already staged — keeps
# re-runs of this notebook idempotent instead of duplicating every document.
existing_docs = uc_query(f"SELECT content_id FROM {UC_CATALOG}.{UC_SCHEMA}.content_documents")
existing_ids = set(existing_docs["content_id"]) if not existing_docs.empty else set()

new_documents = [d for d in documents if d["content_id"] not in existing_ids]
doc_rows = [tuple(d[c] for c in DOC_COLUMNS) for d in new_documents]

uc_insert_many("content_documents", DOC_COLUMNS, doc_rows)
print(f"Appended {len(doc_rows)} new rows ({len(documents) - len(doc_rows)} already staged) "
      f"to {UC_CATALOG}.{UC_SCHEMA}.content_documents")
