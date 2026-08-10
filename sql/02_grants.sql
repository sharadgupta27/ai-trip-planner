-- =============================================================================
-- 02_grants.sql
-- Role + privilege setup for the Lakebase Postgres database.
--
-- Run in the SQL editor *inside the Lakebase UI* (branch `production`,
-- database `databricks_postgres`), as the project owner, AFTER
-- 01_lakebase_schema.sql. Not the workspace SQL Editor — that talks to a SQL
-- warehouse and speaks Databricks SQL, not Postgres.
--
-- There are two ways to authenticate to Lakebase. Run SECTION A or SECTION B
-- to match the LAKEBASE_AUTH you chose in notebooks/00_common.py.
-- =============================================================================


-- =============================================================================
-- SECTION A — password auth (recommended; the default in 00_common.py)
--
-- One native Postgres role with a static password, used by both the pipeline
-- notebooks and the deployed app. Requires password logins to be enabled on
-- the project first: Lakebase > project > Settings > Database connections >
-- tick "Password (Native Postgres roles)" > Save. Without that, a perfectly
-- correct role and a perfectly correct URL still fail with
-- "password authentication failed".
--
-- Password must be >= 12 chars mixing lower/UPPER/digit/symbol.
-- =============================================================================

CREATE ROLE trip_app WITH LOGIN PASSWORD 'Change-This-Password-1!';

GRANT CONNECT ON DATABASE databricks_postgres TO trip_app;
GRANT USAGE   ON SCHEMA   trip_planner        TO trip_app;

GRANT SELECT, INSERT, UPDATE, DELETE
    ON ALL TABLES IN SCHEMA trip_planner TO trip_app;

-- Every table here uses BIGSERIAL. Table-level GRANT INSERT is NOT enough:
-- Postgres checks the sequence ACL separately, and the failure names a
-- sequence you never explicitly created.
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA trip_planner TO trip_app;

ALTER DEFAULT PRIVILEGES IN SCHEMA trip_planner
    GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO trip_app;
ALTER DEFAULT PRIVILEGES IN SCHEMA trip_planner
    GRANT USAGE, SELECT ON SEQUENCES TO trip_app;

ALTER ROLE trip_app SET search_path = trip_planner, public;

-- Ownership transfer — REQUIRED, not cleanup. ALTER TABLE, CREATE INDEX,
-- REINDEX and ANALYZE/VACUUM check OWNERSHIP, not a GRANT.
ALTER SCHEMA trip_planner            OWNER TO trip_app;
ALTER TABLE trip_planner.users               OWNER TO trip_app;
ALTER TABLE trip_planner.trips               OWNER TO trip_app;
ALTER TABLE trip_planner.destinations        OWNER TO trip_app;
ALTER TABLE trip_planner.activities          OWNER TO trip_app;
ALTER TABLE trip_planner.itinerary_items     OWNER TO trip_app;
ALTER TABLE trip_planner.weather_snapshots   OWNER TO trip_app;
ALTER TABLE trip_planner.packing_items       OWNER TO trip_app;
ALTER TABLE trip_planner.itinerary_change_log OWNER TO trip_app;

-- Verify: 8 tables, all owned by trip_app.
SELECT tablename, tableowner
FROM pg_tables
WHERE schemaname = 'trip_planner'
ORDER BY tablename;


-- =============================================================================
-- SECTION B — OAuth auth (only if your workspace exposes the Postgres
-- credential API and you set LAKEBASE_AUTH = "oauth")
--
-- No CREATE ROLE and no password: Databricks maintains a Postgres role for
-- each identity that connects, so you only grant privileges. Replace
-- your_email@example.com with your workspace login.
--
-- A role only exists once that identity has actually been attached to this
-- Lakebase project. Your own role exists as soon as you created it (Step 1).
-- The app's service principal role does NOT exist until the app is deployed
-- AND the Lakebase resource is attached to it — that grant is 02b_grants_app.sql,
-- run only after Step 9. Running it early fails with
-- `role "..." does not exist` (SQLSTATE 42704).
-- =============================================================================

-- GRANT USAGE ON SCHEMA trip_planner TO "your_email@example.com";
-- GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA trip_planner TO "your_email@example.com";
-- GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA trip_planner TO "your_email@example.com";
--
-- ALTER DEFAULT PRIVILEGES IN SCHEMA trip_planner
--     GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO "your_email@example.com";
-- ALTER DEFAULT PRIVILEGES IN SCHEMA trip_planner
--     GRANT USAGE, SELECT ON SEQUENCES TO "your_email@example.com";
