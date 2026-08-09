# AI Trip and Outdoor Activity Planner — Build Instructions

Step-by-step guide to building this capstone project on **Databricks Free
Edition** (not Premium/Pro). Users save destinations and preferences, then
ask an agent to build a weather-aware itinerary that reschedules outdoor
activities around rain/air-quality and explains every change it makes.

## What satisfies each capstone requirement

| Requirement | How this project satisfies it |
|---|---|
| Spark data pipeline | `notebooks/01`–`04`, orchestrated as a Databricks Workflow (`notebooks/job_definition.json`) |
| Third-party API integration | Open-Meteo Geocoding, Weather, Air Quality APIs + Wikimedia REST API |
| Unstructured data processing | Wikipedia summaries/attraction text embedded via a Foundation Model API embedding endpoint (`notebooks/04_generate_embeddings.py`) |
| Databricks App with frontend | `app/app.py` (Streamlit), deployed as a Databricks App |
| AI agent with real read + write tools | `app/agent/` — semantic search + weather lookups (reads) and itinerary/packing-list mutations (writes) against Lakebase |

## Free Edition constraints to know before you start

- **No classic clusters.** All compute is serverless (notebooks, jobs, SQL
  warehouses, Apps). Never define a `new_cluster`/`job_cluster` block —
  Free Edition rejects it. The job definition in this repo already omits one.
- **Single workspace, no SLA, limited DBU credits.** Keep the pipeline
  schedule light (this project defaults to once daily) and keep the
  `FORECAST_DAYS` window small (7 days) to control Foundation Model API
  token spend on embeddings.
- **Lakebase (managed Postgres) is used for OLTP tables** (`users`, `trips`,
  `destinations`, etc.) per the capstone spec's "Lakebase tables" list.
  Lakebase is available in Free Edition as of 2025 but is still evolving —
  if your workspace doesn't expose it yet, see the **Fallback** callout in
  Step 2.
- **No pgvector on Lakebase yet**, so embeddings live in a Unity Catalog
  Delta table instead, with retrieval done via a cosine-similarity scan in
  Python (`app/agent/embeddings.py`). If your workspace has Mosaic AI Vector
  Search enabled, `sql/03_unity_catalog_setup.sql` has a commented-out
  section to swap in a real vector index.

---

This entire build is done through the Databricks **web UI** — no Databricks
CLI, no local `psql`, nothing installed on your machine. Every step below
uses a browser tab.

## Step 0 — Prerequisites

1. Sign up / log in at [databricks.com/learn/free-edition](https://www.databricks.com/learn/free-edition) and open your workspace in the browser.
2. Confirm you're on Free Edition: workspace **Settings → Account → Plan** should say "Free Edition" (not "Premium"/"Enterprise").
3. That's it — no local installs required. All SQL, notebook, job, and app work happens in the workspace UI.

---

## Step 1 — Import this project into your workspace

You'll create the notebook files and app files directly in the browser by
pasting in the contents of the files in this repo (`notebooks/*.py` and
`app/*`). The `sql/` folder is never imported as workspace files — you'll
paste its contents straight into the web SQL Editor in later steps.

1. In the workspace sidebar, click **Workspace → Users → (your user)**,
   then **Create → Folder**, name it `ai-trip-planner`.
2. Inside it, create a subfolder `notebooks`. For each of these five files —
   [`00_common.py`](notebooks/00_common.py), [`01_geocode_destinations.py`](notebooks/01_geocode_destinations.py),
   [`02_fetch_weather_and_air_quality.py`](notebooks/02_fetch_weather_and_air_quality.py),
   [`03_fetch_wikimedia_content.py`](notebooks/03_fetch_wikimedia_content.py),
   [`04_generate_embeddings.py`](notebooks/04_generate_embeddings.py) — click
   **Create → Notebook** in the `notebooks` folder, name it to match (no
   `.py` extension needed, language **Python**), then copy/paste the file's
   content into the notebook. Because each file starts with the
   `# Databricks notebook source` marker and `# COMMAND ----------` cell
   separators, pasting the whole file into a single fresh cell will
   auto-split it into the right cells.
3. You do not need to import `notebooks/job_definition.json` as a file —
   you'll paste its JSON into the Workflows UI directly in Step 7.
4. The `app/` folder is uploaded separately, straight into the Databricks
   Apps UI — see Step 8. You don't need to pre-create it in the Workspace
   file browser.

---

## Step 2 — Create the Lakebase Postgres instance (OLTP tables)

1. In the workspace sidebar: **Compute → Lakebase** (or search "Lakebase" in
   the top search bar) → **Create database instance**.
2. Name it `trip-planner-db`, pick the smallest/free-tier instance size
   offered, and create it. Wait for status **Available**.
3. Open the instance's **Connect** panel and note down:
   - Host
   - Port (default `5432`)
   - Database name (default `databricks_postgres` or similar)
   - Your connection role name (Free Edition ties this to your workspace
     login identity automatically — usually your email)

   You won't set a password anywhere: every Databricks identity that
   touches this instance authenticates with a short-lived OAuth token
   minted on the fly by the SDK (see `notebooks/00_common.py` and
   `app/agent/db.py`), so there's no credential to copy or store.

**Fallback if Lakebase isn't available in your workspace yet:** create the
same tables as managed Delta tables in Unity Catalog instead (a catalog
called `trip_planner_catalog`, schema `trip_planner`) and have the Spark
notebooks/app read/write via Delta rather than JDBC/psycopg2. The table
DDL in `sql/01_lakebase_schema.sql` translates almost 1:1 to Delta
(`BIGSERIAL` → `BIGINT GENERATED ALWAYS AS IDENTITY`, `JSONB` → `STRING`
with `from_json`/`to_json`, `TIMESTAMPTZ` → `TIMESTAMP`).

### 2a. Run the schema — web SQL Editor, no psql needed

Lakebase Postgres instances are registered as a catalog in Unity Catalog,
so you query and run DDL against them from the same **SQL Editor** you'd
use for any Databricks SQL query — no external Postgres client required.

1. In the sidebar, open **SQL Editor**.
2. In the schema/catalog picker at the top, select your Lakebase instance's
   catalog (it will be named after the instance, e.g. `trip-planner-db` or
   `trip_planner_db`).
3. Open [`sql/01_lakebase_schema.sql`](sql/01_lakebase_schema.sql), copy its
   full contents, paste into a new SQL Editor tab, and **Run**. This creates
   the `trip_planner` schema and these tables: `users`, `trips`,
   `destinations`, `activities`, `itinerary_items`, `weather_snapshots`,
   `packing_items`, `itinerary_change_log`.

### 2b. Apply grants

Copy [`sql/02_grants.sql`](sql/02_grants.sql) into a new SQL Editor tab,
replace the placeholder identities (`your_email@example.com` and, after
Step 8, the App's service principal application ID from its
**Authorization** tab) with your real values, and run it. There's no
`CREATE ROLE`/password step — grants go straight onto the Postgres role
Databricks already maintains for each identity.

### 2c. Load demo seed data (optional but recommended)

Copy [`sql/04_seed_data.sql`](sql/04_seed_data.sql) into a new SQL Editor
tab and run it. Inserts one demo user, one trip ("Pacific Northwest
Adventure"), two destinations (Seattle, Olympic National Park) with no
coordinates yet, four sample activities with weather/AQI thresholds, and a
starter packing list.

---

## Step 3 — Create the Unity Catalog objects (unstructured content + embeddings)

Open a new notebook or the **SQL Editor** in your workspace (this step uses
Databricks SQL, not the Postgres client) and run
[`sql/03_unity_catalog_setup.sql`](sql/03_unity_catalog_setup.sql):

```sql
CREATE CATALOG IF NOT EXISTS trip_planner_catalog;
USE CATALOG trip_planner_catalog;
-- If your Free Edition workspace blocks CREATE CATALOG, run `USE CATALOG workspace;`
-- (or your workspace's default catalog) and continue below instead.

CREATE SCHEMA IF NOT EXISTS trip_planner;
USE SCHEMA trip_planner;

CREATE TABLE IF NOT EXISTS content_documents (
    content_id STRING NOT NULL, content_type STRING NOT NULL, source_id BIGINT NOT NULL,
    trip_id BIGINT, title STRING, text STRING NOT NULL, source_url STRING,
    fetched_at TIMESTAMP, ingested_at TIMESTAMP
) USING DELTA TBLPROPERTIES (delta.enableChangeDataFeed = true);

CREATE TABLE IF NOT EXISTS content_embeddings (
    content_id STRING NOT NULL, content_type STRING NOT NULL, source_id BIGINT NOT NULL,
    trip_id BIGINT, text STRING NOT NULL, embedding ARRAY<FLOAT> NOT NULL,
    embedding_model STRING NOT NULL, created_at TIMESTAMP NOT NULL
) USING DELTA;
```

Then grant access (replace the placeholder email with your own workspace
identity, or a group):

```sql
GRANT USE CATALOG ON CATALOG trip_planner_catalog TO `your_email@example.com`;
GRANT USE SCHEMA ON SCHEMA trip_planner_catalog.trip_planner TO `your_email@example.com`;
GRANT SELECT, MODIFY ON TABLE trip_planner_catalog.trip_planner.content_documents TO `your_email@example.com`;
GRANT SELECT, MODIFY ON TABLE trip_planner_catalog.trip_planner.content_embeddings TO `your_email@example.com`;
```

---

## Step 4 — Enable a Foundation Model API endpoint (for embeddings + chat)

Free Edition includes pay-per-token access to Databricks Foundation Model
APIs — no cluster/GPU provisioning needed.

1. **Compute → Serving** in the sidebar. Confirm these pay-per-token
   endpoints are listed (they're provisioned by default in most
   workspaces): `databricks-gte-large-en` (embeddings) and a chat model
   such as `databricks-meta-llama-3-3-70b-instruct` (or whichever chat
   endpoint your workspace has enabled — Databricks periodically changes
   the default roster, so pick any instruction-tuned chat endpoint listed
   under **Serving**).
2. If you don't see them, go to **Serving → Create serving endpoint** and
   provision a Foundation Model API pay-per-token endpoint for each.
3. Note the exact endpoint names — you'll set them as `EMBEDDING_ENDPOINT`
   and `CHAT_ENDPOINT` in Step 8.

---

## Step 5 — Point the notebooks at your Lakebase instance

No secret scope needed — since there's no password to protect (Step 2
covered why), the pipeline notebooks just need the plain connection
constants at the top of `00_common.py`. Open that notebook in the
Workspace UI and edit the block under **"EDIT THESE"**:

```python
LAKEBASE_INSTANCE_NAME = "trip-planner-db"
LAKEBASE_HOST = "<instance>.database.cloud.databricks.com"   # from Step 2, Connect panel
LAKEBASE_PORT = "5432"
LAKEBASE_DB = "databricks_postgres"
LAKEBASE_USER = "<your-databricks-email>"
```

Save the notebook. Every other notebook pulls these values in via
`%run ./00_common`.

---

## Step 6 — Run the Spark pipeline notebooks once, in order

Open each notebook under the `ai-trip-planner/notebooks` folder you created
in Step 1 and click **Run All** (serverless notebook compute spins up
automatically):

1. **`01_geocode_destinations`** — calls the Open-Meteo Geocoding API for
   any destination missing lat/lon, writes coordinates + timezone back to
   Lakebase.
2. **`02_fetch_weather_and_air_quality`** — for every destination on an
   active trip, calls the Open-Meteo Weather API and Air Quality API in
   parallel (`mapInPandas`) and upserts hourly forecasts into
   `weather_snapshots`.
3. **`03_fetch_wikimedia_content`** — pulls a plain-language summary per
   destination and nearby attractions from the Wikimedia REST API
   (unstructured text), writes descriptions back to Lakebase, and stages
   all text into the Unity Catalog `content_documents` Delta table.
4. **`04_generate_embeddings`** — embeds any new `content_documents` rows
   using the `databricks-gte-large-en` Foundation Model API endpoint
   (parallelized via `mapInPandas`) and appends vectors to
   `content_embeddings`.

Verify: `SELECT * FROM trip_planner_catalog.trip_planner.content_embeddings LIMIT 10;`
in the SQL editor should return rows with populated `embedding` arrays.

---

## Step 7 — Schedule the pipeline as a Workflow

1. **Workflows → Create Job**.
2. Click the **⋮** menu → **Edit as JSON**, and paste the contents of
   [`notebooks/job_definition.json`](notebooks/job_definition.json) — first
   update every `notebook_path` to match where you actually created the
   notebooks in Step 1 (open one of the notebooks and copy its path from
   the breadcrumb at the top of the page, e.g.
   `/Workspace/Users/you@example.com/ai-trip-planner/notebooks/01_geocode_destinations`).
3. This wires up: `geocode_destinations` → (`fetch_weather_and_air_quality`,
   `fetch_wikimedia_content`) → `generate_embeddings`, on a daily
   `0 0 6 * * ?` UTC cron, **paused by default** — flip `pause_status` to
   `UNPAUSED` (or toggle it in the UI) once you've verified a manual run
   succeeds.
4. Click **Run now** once to confirm it succeeds end-to-end on serverless
   job compute before unpausing the schedule.

---

## Step 8 — Deploy the Databricks App (frontend)

1. **Compute → Apps → Create App** → choose **Custom** (not a template) →
   name it `ai-trip-planner`. Wait for the app's placeholder workspace
   folder to be created.
2. Open the app's built-in **code editor** (the Apps UI gives you a file
   browser/editor right in the browser — no external upload tooling
   needed) and recreate the `app/` folder's contents there:
   - `app.py`, `app.yaml`, `requirements.txt` at the top level — paste in
     the contents of [`app/app.py`](app/app.py), [`app/app.yaml`](app/app.yaml),
     [`app/requirements.txt`](app/requirements.txt).
   - an `agent/` subfolder containing `__init__.py` (empty file), `db.py`,
     `embeddings.py`, `tools.py`, `agent.py` — paste in the matching files
     from [`app/agent/`](app/agent/).
3. Before deploying, create a small serverless SQL warehouse if you don't
   have one: **SQL Warehouses → Create**, smallest "Serverless" size
   (included in Free Edition), start it, and open its **Connection
   details** to copy the HTTP path.
4. Edit `app.yaml` in the code editor and fill in the real values for each
   `value:` field (these are plain env vars — no secret type needed, since
   the app authenticates via its own Databricks identity, not a password):

   | Key | Value |
   |---|---|
   | `LAKEBASE_INSTANCE_NAME` | `trip-planner-db` |
   | `LAKEBASE_HOST` | your Lakebase host (Step 2 Connect panel) |
   | `LAKEBASE_PORT` | `5432` |
   | `LAKEBASE_DB` | your Lakebase database name |
   | `LAKEBASE_USER` | leave as your email for now; switch to the app's own service principal ID once you've granted it access in Step 2b |
   | `DATABRICKS_SQL_HTTP_PATH` | the HTTP path from step 3 above |
   | `UC_CATALOG` | `trip_planner_catalog` |
   | `UC_SCHEMA` | `trip_planner` |
   | `CHAT_ENDPOINT` | the chat endpoint name from Step 4 |
   | `EMBEDDING_ENDPOINT` | `databricks-gte-large-en` |

5. Still in the Apps UI, go to **Edit → App resources → Add resource** and
   attach the Lakebase database instance and the SQL warehouse you created —
   this is what grants the app's service principal permission to reach
   them (separate from, and in addition to, the SQL grants in Step 2b).
6. Click **Deploy**. Free Edition Apps run on a small shared serverless
   quota — first deploy can take a minute or two.
7. Once deployed, open the app's **Authorization** tab and copy its service
   principal application ID, then go back to Step 2b's grants and run them
   for that identity too (so the deployed app — not just you — can write to
   Lakebase). Also update `LAKEBASE_USER` in `app.yaml` to that ID and
   redeploy.
8. Open the App URL. You should see the **Itinerary**, **Destinations**,
   **Packing List**, and **Ask the Agent** tabs populated from the seed data.

---

## Step 9 — Exercise the agent

In the **Ask the Agent** tab, try:

- *"What's there to do near Olympic National Park?"* → agent calls
  `search_trip_content` (semantic retrieval over embedded Wikipedia text).
- *"Build me a 3-day itinerary starting tomorrow."* → agent calls
  `list_candidate_activities` + `get_weather_forecast`, then
  `create_itinerary_item` repeatedly (a real write).
- *"Check tomorrow's weather in Seattle — will kayaking work?"* → agent
  calls `get_weather_forecast`, compares against the activity's
  `max_wind_kmh`/`max_precip_prob_pct` thresholds, and either confirms or
  calls `reschedule_itinerary_item` with an explanation (also visible in
  the Itinerary tab's "Recent agent changes & explanations" panel, backed
  by `itinerary_change_log`).
- *"Add sunscreen and a dry bag to my packing list."* → agent calls
  `add_packing_item` (a write), reflected immediately in the Packing List tab.

---

## Step 10 — Re-running the pipeline for new trips

Whenever a user adds a new trip/destination through the app (or directly
via SQL), just re-run the Workflow from Step 7 (or `Run now` manually) —
`01_geocode_destinations` and `03_fetch_wikimedia_content` only process rows
that are missing data, so re-runs are cheap and idempotent
(`weather_snapshots` upserts on the `(destination_id, forecast_date,
forecast_hour)` unique constraint; `content_embeddings` skips
already-embedded `content_id`s via a left-anti join).

---

## Project layout

```
ai-trip-planner/
├── Instructions.md                 ← this file
├── sql/
│   ├── 01_lakebase_schema.sql      ← OLTP tables (Postgres/Lakebase)
│   ├── 02_grants.sql               ← roles + grants (Postgres/Lakebase)
│   ├── 03_unity_catalog_setup.sql  ← Delta tables + grants (Unity Catalog)
│   └── 04_seed_data.sql            ← demo trip/destinations/activities
├── notebooks/
│   ├── 00_common.py                ← shared JDBC/psycopg2 helpers
│   ├── 01_geocode_destinations.py
│   ├── 02_fetch_weather_and_air_quality.py
│   ├── 03_fetch_wikimedia_content.py
│   ├── 04_generate_embeddings.py
│   └── job_definition.json         ← Workflow definition (serverless, no clusters)
└── app/
    ├── app.py                      ← Streamlit frontend
    ├── app.yaml                    ← Databricks App config
    ├── requirements.txt
    └── agent/
        ├── db.py                   ← Lakebase connection helper (OAuth token, no stored password)
        ├── embeddings.py           ← semantic search over content_embeddings
        ├── tools.py                ← agent's read + write tools
        └── agent.py                ← tool-calling loop (Foundation Model API)
```
