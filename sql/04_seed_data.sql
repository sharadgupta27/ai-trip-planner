-- =============================================================================
-- 04_seed_data.sql
-- Minimal demo data so the Databricks App has something to show and the
-- pipeline notebooks have destinations to geocode/forecast/embed on first run.
-- Run against Lakebase after 01_lakebase_schema.sql and 02_grants.sql.
--
-- Safe to re-run: every insert is guarded by a NOT EXISTS / ON CONFLICT check,
-- so a second run adds nothing rather than creating a duplicate trip whose
-- destinations then get geocoded and forecast all over again.
-- =============================================================================

INSERT INTO trip_planner.users (email, display_name, preferences)
VALUES ('demo.user@example.com', 'Demo User', '{"likes": ["hiking", "kayaking", "museums"], "avoid": ["extreme heat"]}')
ON CONFLICT (email) DO NOTHING;

INSERT INTO trip_planner.trips (user_id, trip_name, start_date, end_date, status)
SELECT u.user_id, 'Pacific Northwest Adventure', CURRENT_DATE + 3, CURRENT_DATE + 8, 'planning'
FROM trip_planner.users u
WHERE u.email = 'demo.user@example.com'
  AND NOT EXISTS (
      SELECT 1 FROM trip_planner.trips t
      WHERE t.user_id = u.user_id AND t.trip_name = 'Pacific Northwest Adventure'
  );

-- Destinations left without lat/lon on purpose — notebooks/01_geocode_destinations
-- fills these in on the first pipeline run. That is how you confirm it ran.
INSERT INTO trip_planner.destinations (trip_id, name)
SELECT t.trip_id, d.name
FROM trip_planner.trips t
CROSS JOIN (VALUES ('Seattle'), ('Olympic National Park')) AS d(name)
WHERE t.trip_name = 'Pacific Northwest Adventure'
  AND NOT EXISTS (
      SELECT 1 FROM trip_planner.destinations x
      WHERE x.trip_id = t.trip_id AND x.name = d.name
  );

-- Sample activities. min/max temp, max wind, max precipitation probability and
-- the air-quality flag are the thresholds the agent checks before it schedules
-- or reschedules anything — they are what make the reasoning auditable.
INSERT INTO trip_planner.activities
    (destination_id, name, category, is_outdoor, description,
     min_temp_c, max_temp_c, max_wind_kmh, max_precip_prob_pct, requires_good_air_quality)
SELECT dest.destination_id, a.name, a.category, a.is_outdoor, a.description,
       a.min_temp_c, a.max_temp_c, a.max_wind_kmh, a.max_precip_prob_pct, a.requires_good_air_quality
FROM trip_planner.destinations dest
JOIN trip_planner.trips t ON t.trip_id = dest.trip_id
JOIN (VALUES
    ('Seattle', 'Kayaking on Puget Sound', 'water_sports', TRUE,
     'Guided sea kayak tour around the Seattle waterfront.', 10, 30, 25, 30, FALSE),
    ('Seattle', 'Pike Place Market Food Tour', 'food', FALSE,
     'Indoor/covered walking food tour, weather-independent.', -10, 45, 100, 100, FALSE),
    ('Olympic National Park', 'Hoh Rainforest Hike', 'hiking', TRUE,
     'Moderate 5-mile loop trail through old-growth temperate rainforest.', 5, 28, 35, 60, TRUE),
    ('Olympic National Park', 'Hurricane Ridge Viewpoint', 'sightseeing', TRUE,
     'Scenic mountain viewpoint, short walk from parking.', -5, 30, 50, 80, TRUE)
) AS a(dest_name, name, category, is_outdoor, description,
       min_temp_c, max_temp_c, max_wind_kmh, max_precip_prob_pct, requires_good_air_quality)
  ON a.dest_name = dest.name
WHERE t.trip_name = 'Pacific Northwest Adventure'
  AND NOT EXISTS (
      SELECT 1 FROM trip_planner.activities x
      WHERE x.destination_id = dest.destination_id AND x.name = a.name
  );

-- Starter packing list
INSERT INTO trip_planner.packing_items (trip_id, item_name, category, quantity, added_by)
SELECT t.trip_id, i.item_name, 'gear', 1, 'user'
FROM trip_planner.trips t
CROSS JOIN (VALUES ('Rain jacket'), ('Hiking boots'), ('Reusable water bottle'), ('Daypack'))
    AS i(item_name)
WHERE t.trip_name = 'Pacific Northwest Adventure'
  AND NOT EXISTS (
      SELECT 1 FROM trip_planner.packing_items x
      WHERE x.trip_id = t.trip_id AND x.item_name = i.item_name
  );

-- Verify: 1 trip, 2 destinations with NULL coordinates, 4 activities, 4 items.
SELECT 'trips' AS table_name, count(*) FROM trip_planner.trips
UNION ALL SELECT 'destinations', count(*) FROM trip_planner.destinations
UNION ALL SELECT 'activities', count(*) FROM trip_planner.activities
UNION ALL SELECT 'packing_items', count(*) FROM trip_planner.packing_items;

SELECT name, latitude, longitude FROM trip_planner.destinations ORDER BY name;
