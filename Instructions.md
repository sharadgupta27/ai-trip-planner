# Step-by-step: AI Trip & Outdoor Activity Planner on Databricks Free Edition

Every click and every SQL command, in order. Written for **Free Edition**, done
entirely in the browser — no Databricks CLI, no local `psql`, nothing installed
on your machine.

**What you're building:** users save destinations and preferences; a daily
pipeline pulls weather, air quality, and Wikipedia content for those
destinations and embeds the text for semantic search; a Streamlit app lets users
browse their trip and chat with an agent that builds a weather-aware itinerary,
reschedules outdoor activities around rain or poor air quality, and explains
every change it makes.

Time: ~90 minutes, most of it waiting on the first pipeline run and the app
build.

| Step | What | Where |
| --- | --- | --- |
| [0](#step-0--free-edition-prerequisites) | Unlock outbound internet | Account settings |
| [1](#step-1--lakebase-project--a-login-role) | Lakebase project + password auth | Lakebase UI |
| [2](#step-2--create-the-schema-all-sql) | **All Postgres SQL** — tables, grants, seed | Lakebase SQL editor |
| [3](#step-3--sql-warehouse--model-endpoints) | Warehouse + chat/embedding endpoints | SQL Warehouses / Serving |
| [4](#step-4--create-the-unity-catalog-tables) | Delta tables for content + embeddings | Workspace SQL Editor |
| [5](#step-5--store-the-lakebase-url-as-a-secret) | Connection URL → secret | Scratch notebook |
| [6](#step-6--create-the-pipeline-notebooks) | Create + configure the 5 notebooks | Workspace |
| [7](#step-7--run-the-pipeline) | First data pull | Notebooks |
| [8](#step-8--schedule-the-pipeline-as-a-workflow) | Daily refresh job | Workflows |
| [9](#step-9--deploy-the-databricks-app) | Frontend + agent | Apps |
| [10](#step-10--demonstrate-the-agent) | 4 demo questions | App chat tab |
| [11](#step-11--verification-sql-for-your-screenshots) | **Verification SQL** | Both SQL editors |

---

## Two SQL editors, and why it matters

This project writes to **two different databases**, and the single most common
way to lose an hour here is running a statement in the wrong one.

| | Lakebase | Unity Catalog |
| --- | --- | --- |
| Holds | `users`, `trips`, `destinations`, `activities`, `itinerary_items`, `weather_snapshots`, `packing_items`, `itinerary_change_log` | `content_documents`, `content_embeddings` |
| Dialect | **Postgres** | **Databricks SQL** |
| Editor | **SQL editor inside the Lakebase UI** | Sidebar → **SQL Editor**, compute = your warehouse |
| Files | `sql/01`, `sql/02`, `sql/04` | `sql/03` |

The tell that you're in the wrong one: `syntax error at or near "CATALOG"`
(a Postgres error message for a Databricks SQL statement), or
`ParseException` on `CREATE SCHEMA IF NOT EXISTS trip_planner;` followed by
`BIGSERIAL` (a Databricks error for a Postgres statement).

Lakebase catalogs registered in Unity Catalog are read-only federated views.
`CREATE TABLE`, `GRANT`, and `CREATE ROLE` against Lakebase must go through the
Lakebase UI's own editor.

---

## Values you'll collect

Steps 1–4 produce values you paste into `00_common.py` and `app.yaml`. Keep this
table open. Most setup failures are a value that was collected but never
propagated to *both* files.

| # | Value | Where you get it | Where it goes |
| --- | --- | --- | --- |
| V1 | Lakebase **connection URL** for `trip_app` (contains the password) | Step 1 → Connect panel | `00_common.py`, secret `database/lakebase-url` |
| V2 | SQL warehouse **HTTP path** | Step 3 → Connection details | `00_common.py`, `app.yaml` |
| V3 | **Embedding endpoint** name (usually `databricks-gte-large-en`) | Step 3 → Serving | `00_common.py`, `app.yaml` |
| V4 | **Chat endpoint** name (must support tool calling) | Step 3 → Serving | `app.yaml` |
| V5 | **Catalog for Delta tables** (`trip_planner_catalog`, or your default) | Step 4 | `00_common.py`, `app.yaml` |
| V6 | **Your workspace email** | Your Databricks login | `sql/03` grants, `WIKI_USER_AGENT` |

---

## Step 0 — Free Edition prerequisites

Free Edition restricts **outbound internet to a small set of trusted domains**.
This pipeline calls four external hosts:

- `geocoding-api.open-meteo.com` — destination name → coordinates
- `api.open-meteo.com` — hourly weather forecast
- `air-quality-api.open-meteo.com` — AQI, PM2.5/PM10, UV, pollen
- `en.wikipedia.org` — destination summaries + nearby attractions

**Unlock them:** verify your identity with LinkedIn. User menu → **Settings** →
look for the verification prompt; Free Edition also surfaces it as a banner on
the workspace landing page. Verification raises several usage limits at the same
time.

> **Do this before Step 7.** If a notebook's `requests.get(...)` hangs or times
> out, this is almost always why — the request never left the workspace network.
> Verifying is much faster than debugging the API code.

None of the four APIs needs a key. Open-Meteo is free for noncommercial use
under its rate limits; Wikimedia only asks for a descriptive `User-Agent`, which
you set in Step 6.

Other Free Edition limits that shape this build:

| Limit | Consequence |
| --- | --- |
| Serverless compute only | Never put a `new_cluster`/`job_cluster` block in the Workflow JSON (Step 8) — it's rejected |
| 1 Lakebase project per account | Reuse the project from Assignment 1/2/3; this is just a new schema in it |
| Up to 3 apps; each runs **24 h** after start/deploy | **Redeploy before demoing** or the URL 503s |
| SQL warehouses auto-stop when idle | Restart before Step 7 and before any Delta query |
| Foundation Model APIs are pay-per-token | Only notebook 04 spends tokens. Keep `FORECAST_DAYS` at 7 |
| No pgvector on Lakebase | Embeddings live in a Delta table; retrieval is a cosine-similarity scan in Python |
| No PySpark needed | The pipeline is plain Python (`requests`, `pandas`, `psycopg2`, Databricks SQL connector) |

---

## Step 1 — Lakebase project + a login role

On Free Edition, Lakebase is an **Autoscaling project** (projects → branches →
computes), not a provisioned "database instance."

1. App switcher (top-left grid icon) → **Lakebase Postgres**.
2. Use your existing project, or **New project** → Postgres 17 → wait ~1 min for
   the compute to go active.
3. **Enable password logins before anything else.** New projects reject native
   Postgres password auth by default, and a perfectly correct role plus a
   perfectly correct URL will still fail until this is on:
   - Project → **Settings** → **Database connections** → tick
     **Password (Native Postgres roles)** → **Save**.
   - If your workspace exposes it per compute instead: branch → **Computes** →
     **Edit** → **Database connections** → same checkbox.

### Why password auth and not OAuth

Databricks also supports minting a short-lived OAuth token per connection
(`generate_database_credential`), which avoids storing a password at all. It's
the nicer design, and the code supports it — but on Free Edition the Postgres
credential API isn't reliably exposed, and the SDK call differs between legacy
provisioned instances (`w.database...instance_names=[...]`) and autoscaling
projects (`w.postgres...endpoint="projects/…/branches/…/endpoints/…"`).

**Password auth is the path this runbook takes**, because it demonstrably works.
If you want OAuth, set `LAKEBASE_AUTH = "oauth"` in `00_common.py`, fill in the
host/user/endpoint block underneath it, run **Section B** of `sql/02_grants.sql`
instead of Section A, and run `sql/02b_grants_app.sql` after Step 9.

---

## Step 2 — Create the schema (all SQL)

Open the **SQL editor inside the Lakebase UI**, with branch **`production`** and
database **`databricks_postgres`** selected. Run as the **project owner** (you
are `databricks_superuser` if you created the project).

### 2a. `sql/01_lakebase_schema.sql` — the eight tables

Paste the whole file and run it. It creates schema `trip_planner` and:

| Table | Holds |
| --- | --- |
| `users` | identity + `preferences` JSONB |
| `trips` | one row per trip, with a `CHECK (end_date >= start_date)` |
| `destinations` | name, coordinates, timezone, Wikipedia description — coordinates filled in by the pipeline |
| `activities` | the schedulable things, each with **weather thresholds** |
| `itinerary_items` | the plan; `created_by` distinguishes user vs agent rows |
| `weather_snapshots` | hourly forecast + AQI, `UNIQUE (destination_id, forecast_date, forecast_hour)` |
| `packing_items` | packing list; `added_by` distinguishes user vs agent |
| `itinerary_change_log` | **why** the agent changed something |

Two design points worth defending in your README:

- The threshold columns on `activities` (`min_temp_c`, `max_temp_c`,
  `max_wind_kmh`, `max_precip_prob_pct`, `requires_good_air_quality`) are what
  turn "the agent moved my kayaking" into a checkable claim. The agent reads
  them, compares against `weather_snapshots`, and has to name the number that
  broke the rule.
- `itinerary_change_log.reason` is `NOT NULL`. It is structurally impossible for
  the agent to reschedule something without recording an explanation.

**Verify:**

```sql
SELECT table_name
FROM information_schema.tables
WHERE table_schema = 'trip_planner'
ORDER BY table_name;
```

Expect eight rows.

### 2b. `sql/02_grants.sql` Section A — the login role

**Mandatory, not optional cleanup.** `sql/01` runs as the project owner, so the
tables belong to the owner — and the notebooks and app connect as a different
role. Without the grants **and** the ownership transfer, the first write fails.

Edit the password first (Lakebase requires ≥ 12 characters mixing
lower/UPPER/digit/symbol), then run Section A. The key lines:

```sql
CREATE ROLE trip_app WITH LOGIN PASSWORD 'Change-This-Password-1!';

GRANT CONNECT ON DATABASE databricks_postgres TO trip_app;
GRANT USAGE   ON SCHEMA   trip_planner        TO trip_app;
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES     IN SCHEMA trip_planner TO trip_app;
GRANT USAGE, SELECT                  ON ALL SEQUENCES  IN SCHEMA trip_planner TO trip_app;

ALTER SCHEMA trip_planner OWNER TO trip_app;
ALTER TABLE  trip_planner.users OWNER TO trip_app;   -- ...and the other seven
```

> **The sequence grants are the trap.** Every table here uses `BIGSERIAL`.
> Table-level `GRANT INSERT` is not enough — Postgres checks the *sequence* ACL
> separately, and the failure message names a sequence you never explicitly
> created. The ownership transfer fixes this as a side effect, but grant them
> anyway so the intent is on the record.

**Verify** — all eight rows must say `trip_app`:

```sql
SELECT tablename, tableowner FROM pg_tables
WHERE schemaname = 'trip_planner' ORDER BY tablename;
```

### 2c. `sql/04_seed_data.sql` — demo data

Paste and run. It inserts one demo user, one trip ("Pacific Northwest
Adventure"), two destinations (Seattle, Olympic National Park) **deliberately
left without coordinates**, four activities with thresholds, and a starter
packing list. Every insert is guarded, so re-running it adds nothing.

The missing coordinates are intentional — Step 7's first notebook fills them in,
which is how you'll confirm the pipeline actually ran.

**Verify:**

```sql
SELECT name, latitude, longitude FROM trip_planner.destinations ORDER BY name;
```

Two rows, both with `NULL` coordinates.

### 2d. Confirm it from the app's point of view

Reconnect to the Lakebase editor **as `trip_app`**, using the very connection URL
you're about to hand the notebooks, and run:

```sql
SELECT current_user, to_regclass('trip_planner.trips') AS trips;

INSERT INTO trip_planner.packing_items (trip_id, item_name, category, added_by)
SELECT trip_id, '__smoke_test__', 'gear', 'agent'
FROM trip_planner.trips LIMIT 1
RETURNING packing_item_id;

DELETE FROM trip_planner.packing_items WHERE item_name = '__smoke_test__';
```

`current_user` must be `trip_app`, `to_regclass` must be non-null, and the
INSERT must return an id. If the INSERT fails on a sequence permission, 2b
didn't fully run.

---

## Step 3 — SQL warehouse + model endpoints

Do this **before** Step 4. Step 4's Delta statements need a SQL warehouse as the
query tab's compute.

### 3a. SQL warehouse

1. Sidebar → **SQL Warehouses → Create**.
2. Smallest **Serverless** size, name it `trip-planner-warehouse`, create, and
   **start** it.
3. **Connection details** → copy the **HTTP path** → **V2**.

Both the pipeline notebooks (writing content + embeddings) and the deployed app
(semantic-search reads) go through this warehouse.

### 3b. Foundation Model endpoints

Sidebar → **Serving**. Most workspaces ship pay-per-token endpoints already.
Find:

- an **embedding** endpoint — `databricks-gte-large-en` → **V3**
- a **chat** endpoint that supports tool calling, e.g.
  `databricks-meta-llama-3-3-70b-instruct` → **V4**

> **The chat endpoint must support tool/function calling** — the agent is inert
> without it. Databricks rotates which models are available by default, so take
> the exact name from your own Serving page rather than assuming the one above
> exists. If the agent later replies in fluent prose but never calls a tool,
> this is the first thing to change.

---

## Step 4 — Create the Unity Catalog tables

These hold the unstructured text and its embeddings. **Databricks SQL, not
Postgres.**

1. Sidebar → **SQL Editor**, a brand new tab.
2. Set the tab's **compute** to `trip-planner-warehouse`. This is a compute
   binding, not just the catalog dropdown.
3. Run `sql/03_unity_catalog_setup.sql`:

```sql
CREATE CATALOG IF NOT EXISTS trip_planner_catalog;
USE CATALOG trip_planner_catalog;

CREATE SCHEMA IF NOT EXISTS trip_planner;
USE SCHEMA trip_planner;

CREATE TABLE IF NOT EXISTS content_documents (
    content_id STRING NOT NULL, content_type STRING NOT NULL, source_id BIGINT NOT NULL,
    trip_id BIGINT, title STRING, text STRING NOT NULL, source_url STRING,
    fetched_at TIMESTAMP, ingested_at TIMESTAMP
) USING DELTA;

CREATE TABLE IF NOT EXISTS content_embeddings (
    content_id STRING NOT NULL, content_type STRING NOT NULL, source_id BIGINT NOT NULL,
    trip_id BIGINT, text STRING NOT NULL, embedding ARRAY<FLOAT> NOT NULL,
    embedding_model STRING NOT NULL, created_at TIMESTAMP NOT NULL
) USING DELTA;
```

Record `trip_planner_catalog` as **V5**.

> **If `CREATE CATALOG` is refused** (some Free Edition workspaces don't allow
> new catalogs), use the default catalog instead: run `USE CATALOG workspace;`,
> skip the `CREATE CATALOG` line, and set **V5** to that name. You must then use
> the same value for `UC_CATALOG` in **both** `00_common.py` (Step 6) and
> `app.yaml` (Step 9) — a mismatch means the pipeline writes to one place and
> the agent searches another, **with no error to tell you**. The symptom is an
> agent that answers cheerfully and never finds an attraction.

**Verify:**

```sql
SHOW TABLES IN trip_planner_catalog.trip_planner;
```

Both tables, empty.

---

## Step 5 — Store the Lakebase URL as a secret

The notebooks read `LAKEBASE_URL` from a constant you paste in (Step 6), but the
**app** must not carry a password in `app.yaml` — that file goes to git. Free
Edition has no UI for secret scopes, so store it from a serverless notebook.

Create a scratch notebook and run:

```python
from databricks.sdk import WorkspaceClient
from databricks.sdk.service import workspace
import getpass

w = WorkspaceClient()
try:
    w.secrets.create_scope(scope="database")
except Exception as e:
    print("scope may already exist:", e)

w.secrets.put_secret(
    scope="database",
    key="lakebase-url",
    string_value=getpass.getpass("Paste the Lakebase URL for trip_app: "),
)
w.secrets.put_acl(scope="database", principal="users",
                  permission=workspace.AclPermission.READ)
print([s.key for s in w.secrets.list_secrets(scope="database")])
```

The URL (**V1**) comes from the Lakebase UI: branch `production` → **Connect** →
the native-role option for `trip_app`, or assemble it yourself:

```
postgresql://trip_app:<password>@<endpoint>.database.<region>.databricks.com:5432/databricks_postgres?sslmode=require
```

`sslmode=require` is mandatory. `getpass` keeps the URL out of both the source
and the cell output — clear the output and delete the scratch notebook once it
succeeds.

---

## Step 6 — Create the pipeline notebooks

1. **Workspace → Users → (your user)** → **Create → Folder**, name it
   `ai-trip-planner`. Inside it, another folder named `notebooks`.
2. In `notebooks`, create five Python notebooks. For each: **Create →
   Notebook**, language **Python**, named exactly as below (no `.py`), then
   paste in the whole source file:

   | Notebook name | Source file |
   | --- | --- |
   | `00_common` | `notebooks/00_common.py` |
   | `01_geocode_destinations` | `notebooks/01_geocode_destinations.py` |
   | `02_fetch_weather_and_air_quality` | `notebooks/02_fetch_weather_and_air_quality.py` |
   | `03_fetch_wikimedia_content` | `notebooks/03_fetch_wikimedia_content.py` |
   | `04_generate_embeddings` | `notebooks/04_generate_embeddings.py` |

   > **Names must match exactly.** Notebooks 01–04 each start with
   > `%run ./00_common`, a relative path that only resolves if `00_common` sits
   > in the same folder under that exact name.

   Each source file begins with `# Databricks notebook source` and uses
   `# COMMAND ----------` separators, so pasting the whole file into one empty
   cell splits it into the right cells automatically.

3. Open `00_common` and fill in the **EDIT THESE** block:

```python
LAKEBASE_AUTH = "password"

LAKEBASE_URL = "postgresql://trip_app:...@...:5432/databricks_postgres?sslmode=require"   # V1

DATABRICKS_SQL_HTTP_PATH = "<sql-warehouse-http-path>"    # V2
UC_CATALOG = "trip_planner_catalog"                       # V5 — must match app.yaml
UC_SCHEMA = "trip_planner"

EMBEDDING_ENDPOINT = "databricks-gte-large-en"            # V3

WIKI_USER_AGENT = "ai-trip-planner/1.0 (you@example.com)" # V6
```

`WIKI_USER_AGENT` is not decoration. Wikimedia answers **403** to requests that
identify only as `python-requests/2.x`. Put a real contact address in it.

### Verify

Start `trip-planner-warehouse` if it auto-stopped. Then run **only**
`00_common`, top to bottom, and uncomment the smoke-test cell at the bottom:

```python
print(read_table("destinations")[["destination_id", "name", "latitude"]])
print(uc_query(f"SELECT COUNT(*) AS n FROM {UC_CATALOG}.{UC_SCHEMA}.content_documents"))
```

Two destinations with null latitude, and a count of 0. This one check exercises
**both** connections — Lakebase and the warehouse — so if it passes, Step 7 is
very likely to work. Re-comment the cell afterwards: notebooks 01–04 pull this
file in with `%run`, so anything live here runs four more times per pass.

---

## Step 7 — Run the pipeline

Open each notebook and click **Run All**, in order. Serverless notebook compute
starts automatically.

| # | Notebook | What it does | Verify (Lakebase editor unless noted) |
| --- | --- | --- | --- |
| 1 | `01_geocode_destinations` | Open-Meteo Geocoding: fills lat/lon/timezone/country for destinations missing them | `SELECT name, latitude FROM trip_planner.destinations;` → coordinates populated |
| 2 | `02_fetch_weather_and_air_quality` | Open-Meteo Weather + Air Quality, fetched concurrently; upserts hourly rows | `SELECT count(*) FROM trip_planner.weather_snapshots;` → ~336 rows (2 destinations × 7 days × 24 h) |
| 3 | `03_fetch_wikimedia_content` | Wikipedia summaries + geosearch attractions, plus activity requirements and user notes → `content_documents`; descriptions → Lakebase | *(warehouse tab)* `SELECT content_type, count(*) FROM trip_planner_catalog.trip_planner.content_documents GROUP BY 1;` → 3–4 content types |
| 4 | `04_generate_embeddings` | Embeds new documents via the embedding endpoint → `content_embeddings` | see below |

Final check, in the **warehouse** tab:

```sql
SELECT content_type, count(*) AS n, size(min(embedding)) AS dims
FROM trip_planner_catalog.trip_planner.content_embeddings
GROUP BY content_type;
```

Several rows with a consistent `dims` (1024 for `gte-large-en`). **If
`content_embeddings` is empty, the agent's semantic search silently returns
nothing** — no error, just an agent that never finds anything. Don't move on
until this returns rows.

Notebook 2 is the slowest (two API calls per destination, 7 days hourly).
Notebook 4 is the only one that costs tokens.

All four are idempotent: geocoding and content fetches skip rows that already
have data, `weather_snapshots` upserts on its unique constraint, and
`04_generate_embeddings` skips `content_id`s already embedded. Notebooks 2–4
exit cleanly with a message rather than failing when there's nothing to do.

---

## Step 8 — Schedule the pipeline as a Workflow

1. Sidebar → **Workflows → Create Job**.
2. Kebab (**⋮**) menu → **Edit as JSON**.
3. Paste `notebooks/job_definition.json`, then replace `YOUR_EMAIL` in all four
   `notebook_path` values. Get the real prefix by opening a notebook and copying
   it from the breadcrumb — e.g.
   `/Workspace/Users/you@example.com/ai-trip-planner/notebooks/01_geocode_destinations`.
   Delete the `_comment_*` keys if the editor rejects them.
4. Save. The job wires up `geocode_destinations` →
   (`fetch_weather_and_air_quality`, `fetch_wikimedia_content`) →
   `generate_embeddings` on a daily `0 0 6 * * ?` UTC cron, **paused**.
5. **Run now** once. Confirm all four tasks go green.
6. Only then unpause the schedule.

> Leave out any cluster definition. Free Edition jobs run on serverless
> automatically and reject `new_cluster`/`job_cluster` blocks. There's no
> `environments` block either — library installs come from the `%pip` cell in
> `00_common`, and notebook tasks don't accept an `environment_key`.

---

## Step 9 — Deploy the Databricks App

1. Sidebar → **Compute → Apps → Create app** → **Custom app**, name it
   `ai-trip-planner`.
2. Open the app's built-in **code editor** and recreate this structure:

   ```text
   app.py
   app.yaml
   requirements.txt
   agent/
     __init__.py        ← empty file, but it MUST exist
     db.py
     embeddings.py
     tools.py
     agent.py
   ```

   Paste from `app/app.py`, `app/app.yaml`, `app/requirements.txt`, and the four
   modules in `app/agent/`.

   > `agent/__init__.py` must exist even though it's empty — without it
   > `from agent import db` fails at startup and the app dies with an import
   > error before rendering anything.

3. Edit `app.yaml` and fill in:

   | Key | Value |
   | --- | --- |
   | `DATABRICKS_SQL_HTTP_PATH` | V2 |
   | `UC_CATALOG` | V5 — **must match `00_common.py` exactly** |
   | `UC_SCHEMA` | `trip_planner` |
   | `CHAT_ENDPOINT` | V4 |
   | `EMBEDDING_ENDPOINT` | V3 |

   Leave the `LAKEBASE_HOST` / `LAKEBASE_USER` / `LAKEBASE_ENDPOINT` /
   `LAKEBASE_INSTANCE_NAME` values empty — those are the OAuth path.

4. **Edit → App resources → Add resource**, twice:
   - **Secret**: scope `database`, key `lakebase-url`, permission **Can read**,
     **Resource key `LAKEBASE_URL`**. The resource key becomes the environment
     variable name `app/agent/db.py` reads, so it has to be exactly that.
   - **SQL warehouse**: `trip-planner-warehouse`, **Can use**.
5. **Deploy.** First build takes a minute or two.
6. Open the app URL. All four tabs — **Itinerary**, **Destinations**, **Packing
   List**, **Ask the Agent** — should load with the seed data.

Because the app connects as `trip_app` (the same role the notebooks use), there
is no service-principal grant step. If you chose OAuth in Step 1 instead, that
step exists and is `sql/02b_grants_app.sql` — deploy first, attach the Lakebase
instance as an App resource, copy the service principal ID from the app's
**Authorization** tab, run the file, set `LAKEBASE_USER` to that ID, and
redeploy. You also have to grant that principal `SELECT` on
`content_embeddings` in the warehouse tab, or `search_trip_content` fails while
every other tab works.

> **24-hour lifetime.** Free Edition apps stop about a day after deploy.
> **Redeploy immediately before your demo** or the URL 503s.

---

## Step 10 — Demonstrate the agent

Open the **Ask the Agent** tab. The capstone needs **at least 3** exchanges;
run these four and screenshot each with the tool calls and the final answer
visible.

| # | Prompt | Should call | What it proves |
| --- | --- | --- | --- |
| 1 | "What's there to do near Olympic National Park?" | `search_trip_content` | Semantic retrieval over embedded Wikipedia text |
| 2 | "Build me a 3-day itinerary starting tomorrow." | `list_candidate_activities`, `get_weather_forecast`, then `create_itinerary_item` ×N | Reads **and real writes** |
| 3 | "Check tomorrow's weather in Seattle — will kayaking work?" | `get_weather_forecast`, then `reschedule_itinerary_item` if thresholds are exceeded | Weather-aware decision + written explanation |
| 4 | "Add sunscreen and a dry bag to my packing list." | `add_packing_item` ×2 | Write reflected immediately in the Packing List tab |

**What a good screenshot shows:** the tool name and arguments the agent chose,
the returned JSON, and a final answer that quotes the actual numbers. "Yes,
bring a rain jacket" without a percentage means the agent is answering from the
model rather than from `weather_snapshots` — check that the tools are actually
attached and that notebook 02 populated rows for that date.

After a reschedule, open the Itinerary tab's **"Recent agent changes &
explanations"** panel. Every reschedule and cancel is logged to
`itinerary_change_log` with the reason the agent gave. That panel is the single
best screenshot in the submission: it shows the agent took a real action *and*
justified it, in one frame.

### Adding your own trip

The seed data is one trip. To add more, insert into Lakebase and re-run the
Workflow (Step 8, **Run now**):

```sql
INSERT INTO trip_planner.trips (user_id, trip_name, start_date, end_date, status)
SELECT user_id, 'My Trip', CURRENT_DATE + 5, CURRENT_DATE + 10, 'planning'
FROM trip_planner.users WHERE email = 'demo.user@example.com';

INSERT INTO trip_planner.destinations (trip_id, name)
SELECT trip_id, 'Portland' FROM trip_planner.trips WHERE trip_name = 'My Trip';
```

Leave `latitude`/`longitude` null — the pipeline geocodes them. Activities are
the one thing the pipeline can't invent: add them yourself, with thresholds, or
the agent has nothing to schedule and nothing to reason about.

---

## Step 11 — Verification SQL (for your screenshots)

Run after Step 10.

**Lakebase editor:**

```sql
-- 1. Did the agent actually write anything? Expect agent-authored rows.
SELECT created_by, status, count(*) AS items
FROM trip_planner.itinerary_items
GROUP BY created_by, status
ORDER BY created_by, status;

-- 2. The explanations. This is the money query.
SELECT created_at, change_type, reason, previous_values, new_values
FROM trip_planner.itinerary_change_log
ORDER BY created_at DESC
LIMIT 10;

-- 3. The weather the decision was made on — join the plan to the forecast and
--    to the activity's own thresholds, so a grader can check the reasoning.
SELECT i.item_id, d.name AS destination, a.name AS activity, i.day_date, i.status,
       a.max_precip_prob_pct AS limit_precip_pct,
       max(w.precipitation_prob_pct) AS observed_max_precip_pct,
       a.max_wind_kmh AS limit_wind_kmh,
       max(w.wind_speed_kmh) AS observed_max_wind_kmh
FROM trip_planner.itinerary_items i
JOIN trip_planner.destinations d ON d.destination_id = i.destination_id
JOIN trip_planner.activities   a ON a.activity_id   = i.activity_id
LEFT JOIN trip_planner.weather_snapshots w
       ON w.destination_id = i.destination_id AND w.forecast_date = i.day_date
GROUP BY i.item_id, d.name, a.name, i.day_date, i.status,
         a.max_precip_prob_pct, a.max_wind_kmh
ORDER BY i.day_date;

-- 4. Pipeline freshness.
SELECT d.name, count(*) AS hourly_rows, min(w.forecast_date) AS from_date,
       max(w.forecast_date) AS to_date, max(w.fetched_at) AS last_fetch
FROM trip_planner.weather_snapshots w
JOIN trip_planner.destinations d ON d.destination_id = w.destination_id
GROUP BY d.name;

-- 5. Agent-added packing items.
SELECT item_name, category, added_by, created_at
FROM trip_planner.packing_items
WHERE added_by = 'agent' ORDER BY created_at DESC;
```

**Warehouse tab:**

```sql
-- 6. The retrieval corpus, and that every document got embedded.
SELECT d.content_type,
       count(*)                        AS documents,
       count(e.content_id)             AS embedded,
       size(min(e.embedding))          AS dims
FROM trip_planner_catalog.trip_planner.content_documents d
LEFT JOIN trip_planner_catalog.trip_planner.content_embeddings e
       ON e.content_id = d.content_id
GROUP BY d.content_type
ORDER BY d.content_type;
```

Query 3 is the one to lead with. It puts the activity's declared limit and the
observed forecast value side by side against the item's status, so "the agent
rescheduled the kayaking because of a 78% rain probability against a 30% limit"
is verifiable from the database rather than taken on trust.

---

## Troubleshooting

| Symptom | Cause / fix |
| --- | --- |
| `requests.get(...)` to Open-Meteo/Wikipedia hangs or times out | Free Edition outbound allowlist — verify via LinkedIn (Step 0) |
| `403` from `en.wikipedia.org` | Generic User-Agent. Set `WIKI_USER_AGENT` in `00_common` to include a real contact (Step 6) |
| `syntax error at or near "CATALOG"` | Databricks SQL sent to Postgres. You're in the Lakebase editor — `sql/03` belongs in the workspace SQL Editor with warehouse compute |
| `ParseException` on `BIGSERIAL` / `CREATE SCHEMA ... trip_planner` | The reverse: Postgres DDL sent to a SQL warehouse. `sql/01`, `02`, `04` belong in the Lakebase UI's editor |
| `password authentication failed` | Password logins not enabled on the project — Step 1.3 |
| `SSL connection is required` | Add `?sslmode=require` to the URL |
| `permission denied for sequence trips_trip_id_seq` | `BIGSERIAL` needs the sequence ACL too. Run the `GRANT USAGE, SELECT ON ALL SEQUENCES` line in `sql/02` Section A |
| `must be owner of table ...` | Tables still belong to the project owner. Run the `ALTER TABLE ... OWNER TO trip_app` block |
| `can't adapt type 'numpy.int64'` | The numpy adapters at the top of `00_common` didn't run — you're on an older copy of the file, or the `%pip`/`restartPython` cell cleared the session. Re-run `00_common` from the top |
| `could not infer the type of the provided parameter` on a Delta insert | Same cause, warehouse side — values must go through `to_py()` before binding |
| `UNBOUND_SQL_PARAMETER` / a literal `%s` in a Databricks SQL error | Connector 3.x uses native `?` parameters; pyformat markers are passed through untouched |
| `AttributeError: 'WorkspaceClient' object has no attribute 'postgres'` | `databricks-sdk` too old. `requirements.txt` pins `>=0.57.0`; the notebook `%pip` cell installs it too |
| Notebooks or app fail with "warehouse not running" | Serverless warehouses auto-stop — restart `trip-planner-warehouse` |
| `04_generate_embeddings` exits with "Nothing new to embed" and the table is empty | `content_documents` was empty — re-run `03_fetch_wikimedia_content` and check it inserted rows |
| Agent answers about destinations but never finds attractions | Empty `content_embeddings`, or `UC_CATALOG` in `app.yaml` doesn't match `00_common.py` (V5) — pipeline wrote one catalog, agent searched another. **No error is raised for this** |
| Agent replies in prose but never calls a tool | `CHAT_ENDPOINT` doesn't support tool calling — pick a different instruction-tuned endpoint under **Serving** (V4) |
| App fails at startup with an import error | `agent/__init__.py` is missing — create it, even empty (Step 9.2) |
| App startup error: "Lakebase is not configured" | The secret resource key isn't `LAKEBASE_URL`, or the resource wasn't attached (Step 9.4) |
| `role "..." does not exist` (SQLSTATE 42704) | OAuth path only. The app SP has no Postgres role until the app is deployed **and** the Lakebase instance is attached as a resource |
| App 503s mid-demo | Free Edition apps stop ~24 h after deploy — redeploy |
| Job fails with a cluster validation error | A `new_cluster`/`job_cluster` block crept into the Workflow JSON — remove it |
| Job rejects `environment_key` | Notebook tasks don't take one. Remove the `environments` block; `%pip` in `00_common` handles dependencies |

---

## Submission checklist

- [ ] LinkedIn verification done (outbound internet unlocked)
- [ ] `sql/01` run; eight tables in `information_schema`
- [ ] `sql/02` Section A run; all eight tables owned by `trip_app`
- [ ] `sql/04` run; two destinations with `NULL` coordinates
- [ ] Step 2d smoke test passes **as `trip_app`** — insert returns an id
- [ ] `sql/03` run in the **warehouse** tab; both Delta tables exist
- [ ] Lakebase URL stored as secret `database/lakebase-url`
- [ ] All 5 notebooks created with exact names; `00_common` filled in; smoke test passes
- [ ] All 4 pipeline notebooks run end-to-end
- [ ] `destinations` have coordinates; `weather_snapshots` populated; `content_embeddings` has rows with consistent dims
- [ ] Workflow created; manual **Run now** green on all 4 tasks
- [ ] App deployed and **Running**; all 4 tabs load with seed data
- [ ] **At least 3** agent transcripts screenshotted with tool calls **and** final answers (4 listed in Step 10)
- [ ] At least one weather-driven reschedule visible in the change-log panel with its explanation
- [ ] Step 11 query 2 — the explanations
- [ ] Step 11 query 3 — declared thresholds vs observed forecast, side by side
- [ ] Step 11 query 6 — every document embedded
- [ ] No secrets in git: no password in `app.yaml`, no `LAKEBASE_URL` committed
- [ ] `README.md` — architecture, APIs, tool list, and any substitutions you made

---

## Project layout

```text
ai-trip-planner/
├── Instructions.md                 ← this file
├── README.md                       ← architecture + requirement mapping
├── sql/
│   ├── 01_lakebase_schema.sql      ← 8 OLTP tables            (Lakebase editor)
│   ├── 02_grants.sql               ← A: password role  B: OAuth grants (Lakebase editor)
│   ├── 02b_grants_app.sql          ← OAuth path only, after Step 9  (Lakebase editor)
│   ├── 03_unity_catalog_setup.sql  ← Delta tables + grants     (warehouse tab)
│   └── 04_seed_data.sql            ← demo trip, guarded/idempotent (Lakebase editor)
├── notebooks/
│   ├── 00_common.py                ← EDIT THESE block + shared helpers
│   ├── 01_geocode_destinations.py  ← Open-Meteo Geocoding
│   ├── 02_fetch_weather_and_air_quality.py  ← Open-Meteo Weather + Air Quality
│   ├── 03_fetch_wikimedia_content.py        ← Wikipedia summaries + geosearch
│   ├── 04_generate_embeddings.py            ← Foundation Model embeddings
│   └── job_definition.json         ← Workflow definition (serverless)
└── app/
    ├── app.py                      ← Streamlit frontend, 4 tabs
    ├── app.yaml                    ← env vars; password lives in a secret resource
    ├── requirements.txt
    └── agent/
        ├── __init__.py             ← must exist (can be empty)
        ├── db.py                   ← Lakebase connection (password or OAuth)
        ├── embeddings.py           ← cosine-similarity search over content_embeddings
        ├── tools.py                ← 5 read tools + 5 write tools
        └── agent.py                ← tool-calling loop
```
