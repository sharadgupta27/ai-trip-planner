# Databricks notebook source
# MAGIC %md
# MAGIC ### 02_fetch_weather_and_air_quality
# MAGIC For every destination attached to a trip that hasn't ended yet, calls the
# MAGIC **Open-Meteo Weather API** and **Open-Meteo Air Quality API** and writes
# MAGIC hourly forecasts into `trip_planner.weather_snapshots`. This is the core
# MAGIC Spark data pipeline step — geocoded destinations are processed in parallel
# MAGIC across executors with `mapInPandas`.

# COMMAND ----------

# MAGIC %run ./00_common

# COMMAND ----------

from pyspark.sql.functions import col, current_date
from pyspark.sql.types import (
    StructType, StructField, LongType, StringType, DoubleType, IntegerType, DateType,
)
import pandas as pd
import requests

active_destinations = (
    read_table("destinations")
    .filter(col("latitude").isNotNull())
    .join(
        read_table("trips").filter(col("end_date") >= current_date()),
        "trip_id",
    )
    .select("destination_id", "latitude", "longitude")
    .distinct()
)
print(f"Active destinations to forecast: {active_destinations.count()}")

# COMMAND ----------

snapshot_schema = StructType([
    StructField("destination_id", LongType()),
    StructField("forecast_date", DateType()),
    StructField("forecast_hour", IntegerType()),
    StructField("temperature_c", DoubleType()),
    StructField("precipitation_mm", DoubleType()),
    StructField("precipitation_prob_pct", DoubleType()),
    StructField("wind_speed_kmh", DoubleType()),
    StructField("weather_code", IntegerType()),
    StructField("uv_index", DoubleType()),
    StructField("aqi_us", DoubleType()),
    StructField("pm2_5", DoubleType()),
    StructField("pm10", DoubleType()),
    StructField("pollen_grass", DoubleType()),
])

FORECAST_DAYS = 7


def fetch_weather_and_aqi(pdf_iter):
    for pdf in pdf_iter:
        out_rows = []
        for _, row in pdf.iterrows():
            dest_id, lat, lon = row["destination_id"], row["latitude"], row["longitude"]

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

            times = w.get("time", [])
            for i, ts in enumerate(times):
                ts_parsed = pd.Timestamp(ts)
                out_rows.append({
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
        yield pd.DataFrame(out_rows, columns=[f.name for f in snapshot_schema.fields])


snapshots_df = active_destinations.repartition(8).mapInPandas(fetch_weather_and_aqi, schema=snapshot_schema)
snapshots_df.cache()
print(f"Fetched {snapshots_df.count()} hourly snapshot rows")

# COMMAND ----------

# MAGIC %md
# MAGIC Upsert into Lakebase: stage to a temp table then `INSERT ... ON CONFLICT`
# MAGIC so re-running this notebook doesn't duplicate rows for the same
# MAGIC destination/date/hour (matches the UNIQUE constraint in the schema).

# COMMAND ----------

write_table(snapshots_df, "weather_snapshots_staging", mode="overwrite")

run_upsert(
    """
    INSERT INTO trip_planner.weather_snapshots (
        destination_id, forecast_date, forecast_hour, temperature_c, precipitation_mm,
        precipitation_prob_pct, wind_speed_kmh, weather_code, uv_index, aqi_us, pm2_5, pm10, pollen_grass
    )
    SELECT destination_id, forecast_date, forecast_hour, temperature_c, precipitation_mm,
           precipitation_prob_pct, wind_speed_kmh, weather_code, uv_index, aqi_us, pm2_5, pm10, pollen_grass
    FROM trip_planner.weather_snapshots_staging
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
)
run_upsert("TRUNCATE trip_planner.weather_snapshots_staging")

print("Weather + air quality upsert complete.")
