-- =============================================================================
-- 02_grants.sql
-- Role/grant setup for the Lakebase Postgres database.
--
-- Databricks Free Edition + web-only workflow: Lakebase does NOT use
-- password-authenticated roles here. Every Databricks identity (your user,
-- or a Databricks App's service principal) that connects to a Lakebase
-- instance is automatically backed by a matching Postgres role — you never
-- run CREATE ROLE ... PASSWORD. You just GRANT privileges on the schema
-- straight to that identity's role name.
--
-- Run this in the Databricks web SQL Editor (Lakebase instances are exposed
-- as a Unity Catalog catalog, so the normal SQL Editor works — no psql /
-- external Postgres client needed). Run it AFTER 01_lakebase_schema.sql.
-- =============================================================================

SET search_path TO trip_planner;

-- 1. Find the exact role name for an identity:
--    - Your own user: usually your workspace login email, e.g. 'you@example.com'
--    - A Databricks App's identity: open Compute > Apps > ai-trip-planner >
--      "Authorization" tab and copy its service principal application ID.
--    Replace the placeholder below with that value before running.

-- 2. Grant schema usage + full read/write to the identity that will run the
--    Spark pipeline notebooks/jobs (while developing, this is just you).
GRANT USAGE ON SCHEMA trip_planner TO "your_email@example.com";
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA trip_planner TO "your_email@example.com";
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA trip_planner TO "your_email@example.com";

-- 3. Grant the same read/write access to the Databricks App's service
--    principal once it exists (after Step 8 in Instructions.md) — this is
--    what lets the agent's write-tools (create/reschedule itinerary items,
--    edit the packing list) work from inside the deployed App.
GRANT USAGE ON SCHEMA trip_planner TO "<app-service-principal-application-id>";
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA trip_planner TO "<app-service-principal-application-id>";
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA trip_planner TO "<app-service-principal-application-id>";

-- 4. (Optional) a read-only identity for BI/reporting — substitute any
--    Databricks user or group you want SELECT-only access for.
GRANT USAGE ON SCHEMA trip_planner TO "readonly_user@example.com";
GRANT SELECT ON ALL TABLES IN SCHEMA trip_planner TO "readonly_user@example.com";

-- 5. Make sure future tables created in this schema inherit the same grants
--    (important once you add tables via migrations later).
ALTER DEFAULT PRIVILEGES IN SCHEMA trip_planner
    GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO "your_email@example.com";
ALTER DEFAULT PRIVILEGES IN SCHEMA trip_planner
    GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO "<app-service-principal-application-id>";
ALTER DEFAULT PRIVILEGES IN SCHEMA trip_planner
    GRANT USAGE, SELECT ON SEQUENCES TO "your_email@example.com";
ALTER DEFAULT PRIVILEGES IN SCHEMA trip_planner
    GRANT USAGE, SELECT ON SEQUENCES TO "<app-service-principal-application-id>";
