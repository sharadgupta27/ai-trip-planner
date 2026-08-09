-- =============================================================================
-- 04_seed_data.sql
-- Minimal demo data so the Databricks App has something to show and the
-- pipeline notebooks have destinations to geocode/forecast/embed on first run.
-- Run against Lakebase after 01_lakebase_schema.sql and 02_grants.sql.
-- =============================================================================

INSERT INTO trip_planner.users (email, display_name, preferences)
VALUES ('demo.user@example.com', 'Demo User', '{"likes": ["hiking", "kayaking", "museums"], "avoid": ["extreme heat"]}')
ON CONFLICT (email) DO NOTHING;

INSERT INTO trip_planner.trips (user_id, trip_name, start_date, end_date, status)
SELECT user_id, 'Pacific Northwest Adventure', CURRENT_DATE + 3, CURRENT_DATE + 8, 'planning'
FROM trip_planner.users WHERE email = 'demo.user@example.com';

-- Destinations left without lat/lon on purpose — notebooks/01_geocode_destinations.py
-- fills these in on first pipeline run.
INSERT INTO trip_planner.destinations (trip_id, name)
SELECT trip_id, 'Seattle' FROM trip_planner.trips WHERE trip_name = 'Pacific Northwest Adventure';

INSERT INTO trip_planner.destinations (trip_id, name)
SELECT trip_id, 'Olympic National Park' FROM trip_planner.trips WHERE trip_name = 'Pacific Northwest Adventure';

-- Sample activities (weather/AQI thresholds the agent checks before scheduling)
INSERT INTO trip_planner.activities
    (destination_id, name, category, is_outdoor, description, min_temp_c, max_temp_c, max_wind_kmh, max_precip_prob_pct, requires_good_air_quality)
SELECT destination_id, 'Kayaking on Puget Sound', 'water_sports', TRUE,
       'Guided sea kayak tour around the Seattle waterfront.', 10, 30, 25, 30, FALSE
FROM trip_planner.destinations WHERE name = 'Seattle';

INSERT INTO trip_planner.activities
    (destination_id, name, category, is_outdoor, description, min_temp_c, max_temp_c, max_wind_kmh, max_precip_prob_pct, requires_good_air_quality)
SELECT destination_id, 'Pike Place Market Food Tour', 'food', FALSE,
       'Indoor/covered walking food tour, weather-independent.', -10, 45, 100, 100, FALSE
FROM trip_planner.destinations WHERE name = 'Seattle';

INSERT INTO trip_planner.activities
    (destination_id, name, category, is_outdoor, description, min_temp_c, max_temp_c, max_wind_kmh, max_precip_prob_pct, requires_good_air_quality)
SELECT destination_id, 'Hoh Rainforest Hike', 'hiking', TRUE,
       'Moderate 5-mile loop trail through old-growth temperate rainforest.', 5, 28, 35, 60, TRUE
FROM trip_planner.destinations WHERE name = 'Olympic National Park';

INSERT INTO trip_planner.activities
    (destination_id, name, category, is_outdoor, description, min_temp_c, max_temp_c, max_wind_kmh, max_precip_prob_pct, requires_good_air_quality)
SELECT destination_id, 'Hurricane Ridge Viewpoint', 'sightseeing', TRUE,
       'Scenic mountain viewpoint, short walk from parking.', -5, 30, 50, 80, TRUE
FROM trip_planner.destinations WHERE name = 'Olympic National Park';

-- Starter packing list
INSERT INTO trip_planner.packing_items (trip_id, item_name, category, quantity, added_by)
SELECT trip_id, unnest(ARRAY['Rain jacket','Hiking boots','Reusable water bottle','Daypack']),
       'gear', 1, 'user'
FROM trip_planner.trips WHERE trip_name = 'Pacific Northwest Adventure';
