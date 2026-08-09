-- =============================================================================
-- 01_lakebase_schema.sql
-- AI Trip and Outdoor Activity Planner — OLTP schema
-- Target: Databricks Lakebase (managed Postgres) Postgres instance
-- Run this with psql / a Postgres client connected to your Lakebase instance,
-- OR via the Databricks SQL editor if your workspace exposes a Lakebase
-- query tab. See Instructions.md Step 3 for connection details.
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS trip_planner;
SET search_path TO trip_planner;

-- ---------------------------------------------------------------------------
-- users
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS trip_planner.users (
    user_id       BIGSERIAL PRIMARY KEY,
    email         TEXT NOT NULL UNIQUE,
    display_name  TEXT NOT NULL,
    home_lat      DOUBLE PRECISION,
    home_lon      DOUBLE PRECISION,
    preferences   JSONB NOT NULL DEFAULT '{}'::JSONB, -- e.g. {"likes": ["hiking","kayaking"], "avoid": ["heat"]}
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- ---------------------------------------------------------------------------
-- trips
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS trip_planner.trips (
    trip_id       BIGSERIAL PRIMARY KEY,
    user_id       BIGINT NOT NULL REFERENCES trip_planner.users(user_id) ON DELETE CASCADE,
    trip_name     TEXT NOT NULL,
    start_date    DATE NOT NULL,
    end_date      DATE NOT NULL,
    status        TEXT NOT NULL DEFAULT 'planning' CHECK (status IN ('planning','confirmed','completed','cancelled')),
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    CHECK (end_date >= start_date)
);

-- ---------------------------------------------------------------------------
-- destinations
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS trip_planner.destinations (
    destination_id  BIGSERIAL PRIMARY KEY,
    trip_id         BIGINT NOT NULL REFERENCES trip_planner.trips(trip_id) ON DELETE CASCADE,
    name            TEXT NOT NULL,
    country         TEXT,
    admin_region    TEXT,
    latitude        DOUBLE PRECISION,
    longitude       DOUBLE PRECISION,
    timezone        TEXT,
    description     TEXT,               -- filled in by the Wikimedia pipeline notebook
    wikipedia_url   TEXT,
    geocoded_at     TIMESTAMPTZ,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_destinations_trip ON trip_planner.destinations(trip_id);
CREATE INDEX IF NOT EXISTS idx_destinations_needs_geocode
    ON trip_planner.destinations(destination_id) WHERE latitude IS NULL;

-- ---------------------------------------------------------------------------
-- activities (catalog of possible outdoor/indoor activities per destination)
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS trip_planner.activities (
    activity_id             BIGSERIAL PRIMARY KEY,
    destination_id          BIGINT NOT NULL REFERENCES trip_planner.destinations(destination_id) ON DELETE CASCADE,
    name                    TEXT NOT NULL,
    category                TEXT,          -- hiking, water_sports, sightseeing, museum, food, ...
    is_outdoor              BOOLEAN NOT NULL DEFAULT TRUE,
    description             TEXT,
    min_temp_c              DOUBLE PRECISION,
    max_temp_c              DOUBLE PRECISION,
    max_wind_kmh            DOUBLE PRECISION,
    max_precip_prob_pct     DOUBLE PRECISION,
    requires_good_air_quality BOOLEAN NOT NULL DEFAULT FALSE,
    created_at              TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_activities_destination ON trip_planner.activities(destination_id);

-- ---------------------------------------------------------------------------
-- itinerary_items
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS trip_planner.itinerary_items (
    item_id         BIGSERIAL PRIMARY KEY,
    trip_id         BIGINT NOT NULL REFERENCES trip_planner.trips(trip_id) ON DELETE CASCADE,
    destination_id  BIGINT NOT NULL REFERENCES trip_planner.destinations(destination_id) ON DELETE CASCADE,
    activity_id     BIGINT REFERENCES trip_planner.activities(activity_id) ON DELETE SET NULL,
    day_date        DATE NOT NULL,
    start_time      TIME,
    end_time        TIME,
    status          TEXT NOT NULL DEFAULT 'scheduled' CHECK (status IN ('scheduled','rescheduled','cancelled','completed')),
    notes           TEXT,
    created_by       TEXT NOT NULL DEFAULT 'user' CHECK (created_by IN ('user','agent')),
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_itinerary_trip_day ON trip_planner.itinerary_items(trip_id, day_date);

-- ---------------------------------------------------------------------------
-- weather_snapshots (hourly forecast + air quality, from Open-Meteo)
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS trip_planner.weather_snapshots (
    snapshot_id             BIGSERIAL PRIMARY KEY,
    destination_id          BIGINT NOT NULL REFERENCES trip_planner.destinations(destination_id) ON DELETE CASCADE,
    forecast_date            DATE NOT NULL,
    forecast_hour            SMALLINT NOT NULL CHECK (forecast_hour BETWEEN 0 AND 23),
    temperature_c            DOUBLE PRECISION,
    precipitation_mm         DOUBLE PRECISION,
    precipitation_prob_pct   DOUBLE PRECISION,
    wind_speed_kmh           DOUBLE PRECISION,
    weather_code             INTEGER,
    uv_index                 DOUBLE PRECISION,
    aqi_us                   DOUBLE PRECISION,
    pm2_5                    DOUBLE PRECISION,
    pm10                     DOUBLE PRECISION,
    pollen_grass              DOUBLE PRECISION,
    fetched_at                TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (destination_id, forecast_date, forecast_hour)
);

CREATE INDEX IF NOT EXISTS idx_weather_destination_date
    ON trip_planner.weather_snapshots(destination_id, forecast_date);

-- ---------------------------------------------------------------------------
-- packing_items
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS trip_planner.packing_items (
    packing_item_id  BIGSERIAL PRIMARY KEY,
    trip_id          BIGINT NOT NULL REFERENCES trip_planner.trips(trip_id) ON DELETE CASCADE,
    item_name        TEXT NOT NULL,
    category         TEXT,           -- clothing, gear, documents, health, electronics
    quantity         INTEGER NOT NULL DEFAULT 1,
    packed           BOOLEAN NOT NULL DEFAULT FALSE,
    added_by         TEXT NOT NULL DEFAULT 'user' CHECK (added_by IN ('user','agent')),
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_packing_trip ON trip_planner.packing_items(trip_id);

-- ---------------------------------------------------------------------------
-- itinerary_change_log — lets the agent explain *why* it changed something
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS trip_planner.itinerary_change_log (
    log_id          BIGSERIAL PRIMARY KEY,
    item_id         BIGINT REFERENCES trip_planner.itinerary_items(item_id) ON DELETE CASCADE,
    trip_id         BIGINT NOT NULL REFERENCES trip_planner.trips(trip_id) ON DELETE CASCADE,
    change_type     TEXT NOT NULL CHECK (change_type IN ('create','reschedule','cancel','update')),
    reason          TEXT NOT NULL,          -- human-readable explanation the agent generated
    previous_values JSONB,
    new_values      JSONB,
    triggered_by    TEXT NOT NULL DEFAULT 'agent' CHECK (triggered_by IN ('user','agent')),
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_change_log_trip ON trip_planner.itinerary_change_log(trip_id);
