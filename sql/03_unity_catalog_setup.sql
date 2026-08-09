-- =============================================================================
-- 03_unity_catalog_setup.sql
-- Unity Catalog objects for the UNSTRUCTURED DATA + EMBEDDINGS side of the
-- project (Delta tables, queried from a Databricks SQL editor cell / notebook
-- — NOT a Postgres client). This is where the Spark pipeline lands embeddings
-- for semantic retrieval, since Databricks Free Edition's Lakebase Postgres
-- does not ship with pgvector enabled.
--
-- Run each statement as a Databricks SQL / notebook %sql cell.
-- =============================================================================

-- 1. Catalog — Free Edition gives every workspace a default catalog
--    (usually named after your workspace or "workspace"/"main"); you can
--    also create your own catalog if your Free Edition workspace allows it.
--    Try CREATE CATALOG first; if it's blocked, just USE the provided default
--    catalog and skip straight to the CREATE SCHEMA statement.
CREATE CATALOG IF NOT EXISTS trip_planner_catalog;
USE CATALOG trip_planner_catalog;
-- If CREATE CATALOG is not permitted in your Free Edition workspace, run:
--   USE CATALOG workspace;   -- or whatever your default catalog is called
--   (then continue below — the schema will be created inside that catalog)

-- 2. Schema for this project
CREATE SCHEMA IF NOT EXISTS trip_planner;
USE SCHEMA trip_planner;

-- 3. Managed Delta table holding raw + unstructured text pulled by the
--    pipeline (destination descriptions, attraction blurbs, activity
--    descriptions, user free-text notes) before embedding.
CREATE TABLE IF NOT EXISTS content_documents (
    content_id     STRING NOT NULL,   -- deterministic hash, see notebook 04
    content_type   STRING NOT NULL,   -- destination_description | attraction | activity_description | user_note
    source_id      BIGINT NOT NULL,   -- destination_id / activity_id / trip_id depending on content_type
    trip_id        BIGINT,
    title          STRING,
    text           STRING NOT NULL,
    source_url     STRING,
    fetched_at     TIMESTAMP,
    ingested_at    TIMESTAMP
)
USING DELTA
TBLPROPERTIES (delta.enableChangeDataFeed = true);

-- 4. Managed Delta table holding the embedding vectors produced by the
--    embeddings notebook. Stored as ARRAY<FLOAT> — retrieval is done with a
--    cosine-similarity UDF (see notebooks/05_generate_embeddings.py and
--    app/agent/embeddings.py) rather than a dedicated vector index, so it
--    works on Free Edition without Mosaic AI Vector Search.
CREATE TABLE IF NOT EXISTS content_embeddings (
    content_id     STRING NOT NULL,
    content_type   STRING NOT NULL,
    source_id      BIGINT NOT NULL,
    trip_id        BIGINT,
    text           STRING NOT NULL,
    embedding      ARRAY<FLOAT> NOT NULL,
    embedding_model STRING NOT NULL,
    created_at     TIMESTAMP NOT NULL
)
USING DELTA;

-- 5. (Optional, if Mosaic AI Vector Search is enabled on your Free Edition
--    workspace) create a vector search index on top of content_embeddings
--    instead of the manual cosine-similarity approach. Uncomment if available:
--
-- CREATE VECTOR SEARCH ENDPOINT trip_planner_vs_endpoint;
-- CREATE TABLE content_embeddings_vs_source ... -- see Databricks docs
-- CREATE VECTOR SEARCH INDEX trip_planner_vs_index
--   ON TABLE trip_planner_catalog.trip_planner.content_documents
--   USING ENDPOINT trip_planner_vs_endpoint
--   COLUMNS (content_id, text)
--   INDEX TYPE DELTA_SYNC
--   EMBEDDING_MODEL_ENDPOINT_NAME 'databricks-gte-large-en';

-- 6. Grants — Unity Catalog uses GRANT/REVOKE against catalog objects
--    (unrelated to the Lakebase Postgres roles in 02_grants.sql).
GRANT USE CATALOG ON CATALOG trip_planner_catalog TO `account users`;
GRANT USE SCHEMA ON SCHEMA trip_planner_catalog.trip_planner TO `account users`;
GRANT SELECT ON TABLE trip_planner_catalog.trip_planner.content_documents TO `account users`;
GRANT SELECT ON TABLE trip_planner_catalog.trip_planner.content_embeddings TO `account users`;

-- Tighter, more realistic grant if you don't want to expose data to every
-- workspace user — replace `account users` above with your own identity or
-- a group, e.g.:
--   GRANT SELECT ON TABLE trip_planner_catalog.trip_planner.content_embeddings
--     TO `your_email@example.com`;

-- Write access for the job/service principal that runs the Spark pipeline
-- (substitute the principal that owns your Databricks Job runs — by default
-- this is just your own user on Free Edition, since jobs run as you):
GRANT MODIFY ON TABLE trip_planner_catalog.trip_planner.content_documents TO `your_email@example.com`;
GRANT MODIFY ON TABLE trip_planner_catalog.trip_planner.content_embeddings TO `your_email@example.com`;
