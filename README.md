# AI Trip and Outdoor Activity Planner

A Databricks capstone project. Users save destinations and preferences, then
ask an agent to build a weather-aware itinerary — the agent reschedules
outdoor activities around rain or poor air quality and explains every change
it makes, in plain language, in the app.

Built for **Databricks Free Edition**, entirely through the web UI (no
Databricks CLI, no local Postgres client). See [`Instructions.md`](Instructions.md)
for the click-by-click setup guide.

## How this satisfies the capstone requirements

| Requirement | Implementation |
| --- | --- |
| Data pipeline | 4 chained notebooks (`notebooks/01`–`04`) orchestrated as a Databricks Workflow (`notebooks/job_definition.json`), running daily on serverless compute |
| Third-party API integration | [Open-Meteo](https://open-meteo.com/) Geocoding, Weather, and Air Quality APIs (keyless); [Wikimedia REST API](https://www.mediawiki.org/wiki/API:Main_page) |
| Unstructured data processing | Destination summaries and nearby-attraction text from Wikipedia, plus activity requirements and user notes, embedded via a Databricks Foundation Model API endpoint (`databricks-gte-large-en`) and stored for semantic retrieval |
| Databricks App with a frontend | `app/app.py` — a Streamlit app with Itinerary, Destinations, Packing List, and chat tabs |
| AI agent with real tools (reads + writes) | `app/agent/` — a tool-calling loop against a Foundation Model API chat endpoint; see [Agent tools](#agent-tools) below |

## Architecture

```text
Open-Meteo APIs ─┐                          ┌─ Lakebase (Postgres): OLTP tables
Wikimedia API   ─┼─ pipeline notebooks  ────┤
                  │  (Workflow job)         └─ Unity Catalog (Delta): content_documents,
                  │                            content_embeddings
                  │
Foundation Model API (chat + embeddings) ───┐
                                             │
                                    Databricks App (Streamlit)
                                    ├── Itinerary / Destinations / Packing List tabs (reads Lakebase)
                                    └── Agent chat tab
                                        ├── reads: semantic search (embeddings),
                                        │          weather forecast, itinerary, packing list
                                        └── writes: create/reschedule/cancel itinerary items,
                                                   add/remove packing items
                                                   (+ itinerary_change_log explains every write)
```

- **Lakebase (managed Postgres)** holds the OLTP tables: `users`, `trips`,
  `destinations`, `activities`, `itinerary_items`, `weather_snapshots`,
  `packing_items`, `itinerary_change_log`. Schema in
  [`sql/01_lakebase_schema.sql`](sql/01_lakebase_schema.sql).
- **Unity Catalog (Delta)** holds unstructured content and its embeddings:
  `content_documents` (raw text) and `content_embeddings` (vectors). Schema
  in [`sql/03_unity_catalog_setup.sql`](sql/03_unity_catalog_setup.sql).
  Free Edition's Lakebase doesn't ship pgvector yet, so retrieval is a
  cosine-similarity scan in Python (`app/agent/embeddings.py`) rather than a
  managed vector index.
- **No PySpark.** Everything — pipeline notebooks, Unity Catalog access, the
  app — is plain Python (`requests`, `pandas`, `psycopg2`, the Databricks
  SQL connector, `ThreadPoolExecutor` for concurrency). Nothing here needs
  distributed compute at this project's scale.
- **Lakebase auth has two modes.** The default is a **native Postgres role
  with a static password** (`trip_app`), stored as a Databricks secret and
  attached to the app as a secret resource — this is what works reliably on
  Free Edition Autoscaling projects. The code also supports **passwordless
  OAuth**, minting short-lived tokens via the Databricks SDK
  (`w.postgres.generate_database_credential(endpoint=...)` for autoscaling
  projects, `w.database.generate_database_credential(instance_names=[...])`
  for legacy provisioned instances); set `LAKEBASE_AUTH = "oauth"` in
  `notebooks/00_common.py` and leave `LAKEBASE_URL` unset in `app.yaml`.
  Foundation Model API and SQL warehouse access always uses the caller's own
  Databricks identity, with no token to configure.

## Data pipeline

Runs daily via a Databricks Workflow (serverless job compute, no clusters):

1. **`01_geocode_destinations`** — Open-Meteo Geocoding API: destination
   name → lat/lon/timezone.
2. **`02_fetch_weather_and_air_quality`** — Open-Meteo Weather + Air Quality
   APIs: hourly forecast, precipitation probability, wind, UV, AQI,
   PM2.5/PM10, pollen — upserted per destination/date/hour.
3. **`03_fetch_wikimedia_content`** — Wikipedia REST API: a plain-language
   destination summary plus nearby attractions (geosearch), staged as
   unstructured text.
4. **`04_generate_embeddings`** — embeds new text via the
   `databricks-gte-large-en` Foundation Model API endpoint and writes
   vectors to `content_embeddings`.

Re-runs are idempotent: geocoding/content steps only touch rows missing
data, weather upserts on a unique `(destination_id, forecast_date,
forecast_hour)` constraint, and embeddings skip already-embedded
`content_id`s.

## Agent tools

The agent (`app/agent/agent.py`) runs a tool-calling loop against a
Foundation Model API chat endpoint. Tools defined in `app/agent/tools.py`:

### Reads / retrieval

- `search_trip_content` — semantic search over embedded destination,
  attraction, activity-requirement, and user-note text
- `get_weather_forecast` — hourly forecast + AQI for a destination/date
- `list_itinerary`, `list_candidate_activities`, `get_packing_list`

### Writes / actions

- `create_itinerary_item`, `reschedule_itinerary_item`,
  `cancel_itinerary_item`
- `add_packing_item`, `remove_packing_item`

Every reschedule/cancel requires a human-readable reason, logged to
`itinerary_change_log` and surfaced in the app's Itinerary tab so the agent's
weather-driven decisions are auditable, not just conversational.

## Repo layout

```text
ai-trip-planner/
├── Instructions.md                 ← click-by-click Free Edition setup guide
├── README.md                       ← this file
├── sql/
│   ├── 01_lakebase_schema.sql      ← OLTP tables (Postgres/Lakebase)
│   ├── 02_grants.sql               ← A: password role  B: OAuth grants (Postgres/Lakebase)
│   ├── 02b_grants_app.sql          ← OAuth path only: App service principal grants, after deploy
│   ├── 03_unity_catalog_setup.sql  ← Delta tables + grants (Unity Catalog)
│   └── 04_seed_data.sql            ← demo trip/destinations/activities
├── notebooks/
│   ├── 00_common.py                ← shared psycopg2 + SQL warehouse helpers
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
        ├── __init__.py             ← must exist (can be empty)
        ├── db.py                   ← Lakebase connection helper (password URL or OAuth token)
        ├── embeddings.py           ← semantic search over content_embeddings
        ├── tools.py                ← agent's read + write tools
        └── agent.py                ← tool-calling loop (Foundation Model API)
```

## Setup

See [`Instructions.md`](Instructions.md) for the full step-by-step guide,
including Free Edition–specific gotchas (outbound internet allowlist, the
24-hour App lifetime, and the passwordless Lakebase auth pattern).

## Known limitations

- Semantic search is a brute-force cosine-similarity scan in Python, not a
  managed vector index — fine at this project's scale, but would need
  Mosaic AI Vector Search (commented out in `sql/03_unity_catalog_setup.sql`)
  to scale past a few thousand documents.
- The chat endpoint name is workspace-dependent — Databricks periodically
  changes which Foundation Model API endpoints are provisioned by default,
  so `CHAT_ENDPOINT` in `app.yaml` may need updating.
- Demo data ships for one trip (`sql/04_seed_data.sql`); real usage assumes
  users/trips are inserted through the app or directly via SQL.
- Wikipedia geosearch is centroid-based, so for a large area like Olympic
  National Park the "nearby attractions" it returns are the geographic
  features closest to the park's centre (glaciers, peaks) rather than the
  visitor destinations a human would name. City destinations retrieve much
  better. Narrowing `gsradius` doesn't fix it; a curated attraction list
  would.
- The OAuth auth path is implemented but not exercised on Free Edition —
  the password path is the tested one.
- The passwordless OAuth path requires `databricks-sdk >= 0.57`; older SDKs
  have no `w.postgres` / `w.database` credential API at all.
