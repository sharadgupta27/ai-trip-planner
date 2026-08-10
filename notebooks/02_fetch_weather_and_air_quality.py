# Databricks notebook source
# MAGIC %md
# MAGIC ### 02_fetch_weather_and_air_quality
# MAGIC For every destination attached to a trip that hasn't ended yet, calls the
# MAGIC **Open-Meteo Weather API** and **Open-Meteo Air Quality API** and writes
# MAGIC hourly forecasts into `trip_planner.weather_snapshots`. Plain Python, with
# MAGIC a `ThreadPoolExecutor` to fan the (I/O-bound) API calls out across
# MAGIC destinations concurrently instead of a Spark job.

# COMMAND ----------

# MAGIC %run ./00_common

# COMMAND ----------

import requests
import pandas as pd
from concurrent.futures import ThreadPoolExecutor, as_completed

trips = read_table("trips", where="end_date >= CURRENT_DATE")
destinations = read_table("destinations", where="latitude IS NOT NULL")
active_destinations = destinations[destinations["trip_id"].isin(trips["trip_id"])].drop_duplicates("destination_id")
print(f"Active destinations to forecast: {len(active_destinations)}")

if active_destinations.empty:
    # Stop cleanly rather than failing the job task — an empty result here is a
    # data state (nothing geocoded yet, or every trip is in the past), not a bug.
    dbutils.notebook.exit(
        "Nothing to forecast. Either no trip ends in the future, or "
        "01_geocode_destinations hasn't populated latitude/longitude yet."
    )

FORECAST_DAYS = 7

# COMMAND ----------


def fetch_weather_and_aqi(dest_row) -> list[dict]:
    dest_id, lat, lon = dest_row["destination_id"], dest_row["latitude"], dest_row["longitude"]

    weather_resp = requests.get(
        "https://api.open-meteo.com/v1/forecast",
        params={
            "latitude": lat,
            "longitude": lon,
            "hourly": "temperature_2m,precipitation,precipitation_probability,"
                      "wind_speed_10m,weather_code,uv_index",
            "forecast_days": FORECAST_DAYS,
            "timezone": "auto",
        },
        timeout=15,
    )
    weather_resp.raise_for_status()
    w = weather_resp.json().get("hourly", {})

    aqi_resp = requests.get(
        "https://air-quality-api.open-meteo.com/v1/air-quality",
        params={
            "latitude": lat,
            "longitude": lon,
            "hourly": "us_aqi,pm2_5,pm10,grass_pollen",
            "forecast_days": FORECAST_DAYS,
            "timezone": "auto",
        },
        timeout=15,
    )
    aqi_resp.raise_for_status()
    a = aqi_resp.json().get("hourly", {})

    rows = []
    times = w.get("time", [])
    for i, ts in enumerate(times):
        ts_parsed = pd.Timestamp(ts)
        rows.append({
            "destination_id": dest_id,
            "forecast_date": ts_parsed.date(),
            "forecast_hour": ts_parsed.hour,
            "temperature_c": w.get("temperature_2m", [None] * len(times))[i],
            "precipitation_mm": w.get("precipitation", [None] * len(times))[i],
            "precipitation_prob_pct": w.get("precipitation_probability", [None] * len(times))[i],
            "wind_speed_kmh": w.get("wind_speed_10m", [None] * len(times))[i],
            "weather_code": w.get("weather_code", [None] * len(times))[i],
            "uv_index": w.get("uv_index", [None] * len(times))[i],
            "aqi_us": a.get("us_aqi", [None] * len(times))[i] if i < len(a.get("us_aqi", [])) else None,
            "pm2_5": a.get("pm2_5", [None] * len(times))[i] if i < len(a.get("pm2_5", [])) else None,
            "pm10": a.get("pm10", [None] * len(times))[i] if i < len(a.get("pm10", [])) else None,
            "pollen_grass": a.get("grass_pollen", [None] * len(times))[i] if i < len(a.get("grass_pollen", [])) else None,
        })
    return rows


all_rows: list[dict] = []
with ThreadPoolExecutor(max_workers=8) as pool:
    futures = [pool.submit(fetch_weather_and_aqi, row) for _, row in active_destinations.iterrows()]
    for future in as_completed(futures):
        all_rows.extend(future.result())

print(f"Fetched {len(all_rows)} hourly snapshot rows")

# COMMAND ----------

# MAGIC %md
# MAGIC Upsert into Lakebase with `INSERT ... ON CONFLICT` so re-running this
# MAGIC notebook doesn't duplicate rows for the same destination/date/hour (matches
# MAGIC the UNIQUE constraint in the schema).

# COMMAND ----------

UPSERT_TEMPLATE = """
INSERT INTO trip_planner.weather_snapshots (
    destination_id, forecast_date, forecast_hour, temperature_c, precipitation_mm,
    precipitation_prob_pct, wind_speed_kmh, weather_code, uv_index, aqi_us, pm2_5, pm10, pollen_grass
) VALUES %s
ON CONFLICT (destination_id, forecast_date, forecast_hour)
DO UPDATE SET
    temperature_c = EXCLUDED.temperature_c,
    precipitation_mm = EXCLUDED.precipitation_mm,
    precipitation_prob_pct = EXCLUDED.precipitation_prob_pct,
    wind_speed_kmh = EXCLUDED.wind_speed_kmh,
    weather_code = EXCLUDED.weather_code,
    uv_index = EXCLUDED.uv_index,
    aqi_us = EXCLUDED.aqi_us,
    pm2_5 = EXCLUDED.pm2_5,
    pm10 = EXCLUDED.pm10,
    pollen_grass = EXCLUDED.pollen_grass,
    fetched_at = now()
"""

columns = [
    "destination_id", "forecast_date", "forecast_hour", "temperature_c", "precipitation_mm",
    "precipitation_prob_pct", "wind_speed_kmh", "weather_code", "uv_index", "aqi_us", "pm2_5", "pm10", "pollen_grass",
]
value_tuples = [tuple(row[c] for c in columns) for row in all_rows]
run_many(UPSERT_TEMPLATE, value_tuples)

print("Weather + air quality upsert complete.")
