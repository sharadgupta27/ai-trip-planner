# Databricks notebook source
# MAGIC %md
# MAGIC ### 01_geocode_destinations
# MAGIC Finds destinations with no lat/lon yet, calls the **Open-Meteo Geocoding API**
# MAGIC (no key required), and writes coordinates + timezone back into Lakebase.
# MAGIC Plain Python — Open-Meteo's geocoding endpoint has no bulk mode, so the
# MAGIC small per-trip destination list is geocoded with a simple loop.

# COMMAND ----------

# MAGIC %run ./00_common

# COMMAND ----------

import requests

pending = read_table("destinations", where="latitude IS NULL")
print(f"Destinations needing geocoding: {len(pending)}")

# COMMAND ----------

geocoded_rows = []
for _, row in pending.iterrows():
    resp = requests.get(
        "https://geocoding-api.open-meteo.com/v1/search",
        params={"name": row["name"], "count": 1, "language": "en", "format": "json"},
        timeout=10,
    )
    resp.raise_for_status()
    results = resp.json().get("results") or []
    if not results:
        continue
    r = results[0]
    geocoded_rows.append({
        "destination_id": row["destination_id"],
        "latitude": r.get("latitude"),
        "longitude": r.get("longitude"),
        "country": r.get("country"),
        "timezone": r.get("timezone"),
    })

print(f"Successfully geocoded {len(geocoded_rows)} of {len(pending)} destinations")

# COMMAND ----------

for row in geocoded_rows:
    run_upsert(
        """
        UPDATE trip_planner.destinations
        SET latitude = %s, longitude = %s, country = %s, timezone = %s, geocoded_at = now()
        WHERE destination_id = %s
        """,
        (row["latitude"], row["longitude"], row["country"], row["timezone"], row["destination_id"]),
    )

print("Geocoding pass complete.")
