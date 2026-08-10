-- =============================================================================
-- 02b_grants_app.sql
-- Grants for the Databricks App's service principal — run AFTER Step 9 in
-- Instructions.md, not before.
--
-- **OAUTH AUTH ONLY.** If you used password auth (Section A of 02_grants.sql,
-- the default), skip this file entirely: the app connects as `trip_app`, which
-- already has every privilege it needs. There is no service-principal Postgres
-- role to grant to.
--
-- Order matters here, or you'll hit `role "..." does not exist` (SQLSTATE
-- 42704): the app's service principal doesn't have a Postgres role in this
-- Lakebase instance until (a) the app has been created/deployed, AND
-- (b) the Lakebase database instance has been attached to it as an App
-- resource (Instructions.md Step 9.4 — Edit > App resources > Add resource).
-- Only once both of those are done does the role actually exist to grant to.
--
-- 1. Deploy the app (Step 9.1–9.5).
-- 2. Attach the Lakebase instance as an App resource (Step 9.4).
-- 3. Open the app's Authorization tab, copy its service principal
--    application ID, and replace the placeholder below with it.
-- 4. Run this file in the SQL Editor.
-- 5. Update LAKEBASE_USER in app.yaml to that same ID and redeploy
--    (Instructions.md Step 9.6).
-- =============================================================================

SET search_path TO trip_planner;

GRANT USAGE ON SCHEMA trip_planner TO "<app-service-principal-application-id>";
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA trip_planner TO "<app-service-principal-application-id>";
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA trip_planner TO "<app-service-principal-application-id>";

ALTER DEFAULT PRIVILEGES IN SCHEMA trip_planner
    GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO "<app-service-principal-application-id>";
ALTER DEFAULT PRIVILEGES IN SCHEMA trip_planner
    GRANT USAGE, SELECT ON SEQUENCES TO "<app-service-principal-application-id>";
