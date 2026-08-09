"""Tool definitions for the trip-planning agent.

Each tool is a plain Python function plus a JSON-schema spec dict, in the
OpenAI-compatible tool-calling format that Databricks Foundation Model API
chat endpoints accept. Tools are split into reads/retrieval (search, list,
get) and writes/actions (create, update, reschedule, packing list edits) so
the agent can both answer questions AND make real changes to the trip data.
"""

from datetime import date
from . import db
from .embeddings import semantic_search

# ---------------------------------------------------------------------------
# READ / RETRIEVE TOOLS
# ---------------------------------------------------------------------------


def search_trip_content(query: str, trip_id: int, top_k: int = 5) -> list[dict]:
    """Semantic search over destination descriptions, nearby attractions, and
    activity descriptions embedded for this trip."""
    return semantic_search(query, trip_id=trip_id, top_k=top_k)


def get_weather_forecast(destination_id: int, day_date: str) -> list[dict]:
    """Hourly weather + air quality forecast for a destination on a given date."""
    return db.query(
        """
        SELECT forecast_hour, temperature_c, precipitation_mm, precipitation_prob_pct,
               wind_speed_kmh, weather_code, uv_index, aqi_us, pm2_5, pm10
        FROM trip_planner.weather_snapshots
        WHERE destination_id = %s AND forecast_date = %s
        ORDER BY forecast_hour
        """,
        (destination_id, day_date),
    )


def list_itinerary(trip_id: int) -> list[dict]:
    """All itinerary items for a trip, ordered chronologically."""
    return db.query(
        """
        SELECT i.item_id, i.destination_id, d.name AS destination_name, i.activity_id,
               a.name AS activity_name, i.day_date, i.start_time, i.end_time, i.status, i.notes
        FROM trip_planner.itinerary_items i
        JOIN trip_planner.destinations d ON d.destination_id = i.destination_id
        LEFT JOIN trip_planner.activities a ON a.activity_id = i.activity_id
        WHERE i.trip_id = %s AND i.status != 'cancelled'
        ORDER BY i.day_date, i.start_time
        """,
        (trip_id,),
    )


def list_candidate_activities(destination_id: int, outdoor_only: bool = False) -> list[dict]:
    """Activities available at a destination, optionally filtered to outdoor-only."""
    sql = """
        SELECT activity_id, name, category, is_outdoor, description,
               min_temp_c, max_temp_c, max_wind_kmh, max_precip_prob_pct,
               requires_good_air_quality
        FROM trip_planner.activities
        WHERE destination_id = %s
    """
    params = (destination_id,)
    if outdoor_only:
        sql += " AND is_outdoor = TRUE"
    return db.query(sql, params)


def get_packing_list(trip_id: int) -> list[dict]:
    """Current packing list for a trip."""
    return db.query(
        "SELECT packing_item_id, item_name, category, quantity, packed FROM trip_planner.packing_items WHERE trip_id = %s",
        (trip_id,),
    )


# ---------------------------------------------------------------------------
# WRITE / ACTION TOOLS
# ---------------------------------------------------------------------------


def create_itinerary_item(
    trip_id: int, destination_id: int, activity_id: int, day_date: str,
    start_time: str, end_time: str, notes: str = "",
) -> dict:
    """Add a new itinerary item (agent-authored)."""
    row = db.execute_returning(
        """
        INSERT INTO trip_planner.itinerary_items
            (trip_id, destination_id, activity_id, day_date, start_time, end_time, notes, created_by)
        VALUES (%s, %s, %s, %s, %s, %s, %s, 'agent')
        RETURNING item_id
        """,
        (trip_id, destination_id, activity_id, day_date, start_time, end_time, notes),
    )
    _log_change(row["item_id"], trip_id, "create", "Agent added a new itinerary item.", None, row)
    return row


def reschedule_itinerary_item(item_id: int, new_day_date: str, new_start_time: str,
                               new_end_time: str, reason: str) -> dict:
    """Move an itinerary item to a new date/time — e.g. because of forecast rain
    or poor air quality — and log why for the user-facing explanation."""
    previous = db.query(
        "SELECT day_date, start_time, end_time, trip_id FROM trip_planner.itinerary_items WHERE item_id = %s",
        (item_id,),
    )
    if not previous:
        raise ValueError(f"itinerary item {item_id} not found")
    prev = previous[0]

    updated = db.execute_returning(
        """
        UPDATE trip_planner.itinerary_items
        SET day_date = %s, start_time = %s, end_time = %s, status = 'rescheduled', updated_at = now()
        WHERE item_id = %s
        RETURNING item_id, day_date, start_time, end_time, status
        """,
        (new_day_date, new_start_time, new_end_time, item_id),
    )
    _log_change(item_id, prev["trip_id"], "reschedule", reason, prev, updated)
    return updated


def cancel_itinerary_item(item_id: int, reason: str) -> dict:
    """Cancel an itinerary item (e.g. activity impossible under forecast conditions)."""
    trip_row = db.query("SELECT trip_id FROM trip_planner.itinerary_items WHERE item_id = %s", (item_id,))
    if not trip_row:
        raise ValueError(f"itinerary item {item_id} not found")
    updated = db.execute_returning(
        "UPDATE trip_planner.itinerary_items SET status = 'cancelled', updated_at = now() WHERE item_id = %s RETURNING item_id, status",
        (item_id,),
    )
    _log_change(item_id, trip_row[0]["trip_id"], "cancel", reason, None, updated)
    return updated


def add_packing_item(trip_id: int, item_name: str, category: str = "gear", quantity: int = 1) -> dict:
    """Add an item to the trip's packing list."""
    return db.execute_returning(
        """
        INSERT INTO trip_planner.packing_items (trip_id, item_name, category, quantity, added_by)
        VALUES (%s, %s, %s, %s, 'agent')
        RETURNING packing_item_id
        """,
        (trip_id, item_name, category, quantity),
    )


def remove_packing_item(packing_item_id: int) -> int:
    """Remove an item from the packing list."""
    return db.execute(
        "DELETE FROM trip_planner.packing_items WHERE packing_item_id = %s", (packing_item_id,)
    )


def _log_change(item_id, trip_id, change_type, reason, previous, new):
    import json

    db.execute(
        """
        INSERT INTO trip_planner.itinerary_change_log
            (item_id, trip_id, change_type, reason, previous_values, new_values, triggered_by)
        VALUES (%s, %s, %s, %s, %s, %s, 'agent')
        """,
        (item_id, trip_id, change_type, reason,
         json.dumps(previous, default=str) if previous else None,
         json.dumps(new, default=str) if new else None),
    )


# ---------------------------------------------------------------------------
# OpenAI-compatible tool schema — passed to the Foundation Model API chat call
# ---------------------------------------------------------------------------

TOOL_REGISTRY = {
    "search_trip_content": search_trip_content,
    "get_weather_forecast": get_weather_forecast,
    "list_itinerary": list_itinerary,
    "list_candidate_activities": list_candidate_activities,
    "get_packing_list": get_packing_list,
    "create_itinerary_item": create_itinerary_item,
    "reschedule_itinerary_item": reschedule_itinerary_item,
    "cancel_itinerary_item": cancel_itinerary_item,
    "add_packing_item": add_packing_item,
    "remove_packing_item": remove_packing_item,
}

TOOL_SPECS = [
    {
        "type": "function",
        "function": {
            "name": "search_trip_content",
            "description": "Semantic search over destination descriptions, nearby attractions, and activity descriptions for a trip.",
            "parameters": {
                "type": "object",
                "properties": {
                    "query": {"type": "string"},
                    "trip_id": {"type": "integer"},
                    "top_k": {"type": "integer", "default": 5},
                },
                "required": ["query", "trip_id"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "get_weather_forecast",
            "description": "Hourly weather and air-quality forecast for a destination on a specific date (YYYY-MM-DD).",
            "parameters": {
                "type": "object",
                "properties": {
                    "destination_id": {"type": "integer"},
                    "day_date": {"type": "string"},
                },
                "required": ["destination_id", "day_date"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "list_itinerary",
            "description": "List all active itinerary items for a trip in chronological order.",
            "parameters": {
                "type": "object",
                "properties": {"trip_id": {"type": "integer"}},
                "required": ["trip_id"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "list_candidate_activities",
            "description": "List activities available at a destination, with their weather/air-quality requirements.",
            "parameters": {
                "type": "object",
                "properties": {
                    "destination_id": {"type": "integer"},
                    "outdoor_only": {"type": "boolean", "default": False},
                },
                "required": ["destination_id"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "get_packing_list",
            "description": "Get the current packing list for a trip.",
            "parameters": {
                "type": "object",
                "properties": {"trip_id": {"type": "integer"}},
                "required": ["trip_id"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "create_itinerary_item",
            "description": "Add a new itinerary item to a trip.",
            "parameters": {
                "type": "object",
                "properties": {
                    "trip_id": {"type": "integer"},
                    "destination_id": {"type": "integer"},
                    "activity_id": {"type": "integer"},
                    "day_date": {"type": "string"},
                    "start_time": {"type": "string"},
                    "end_time": {"type": "string"},
                    "notes": {"type": "string"},
                },
                "required": ["trip_id", "destination_id", "activity_id", "day_date", "start_time", "end_time"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "reschedule_itinerary_item",
            "description": "Move an itinerary item to a new date/time (e.g. to avoid forecast rain or poor air quality). Always pass a human-readable reason.",
            "parameters": {
                "type": "object",
                "properties": {
                    "item_id": {"type": "integer"},
                    "new_day_date": {"type": "string"},
                    "new_start_time": {"type": "string"},
                    "new_end_time": {"type": "string"},
                    "reason": {"type": "string"},
                },
                "required": ["item_id", "new_day_date", "new_start_time", "new_end_time", "reason"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "cancel_itinerary_item",
            "description": "Cancel an itinerary item. Always pass a human-readable reason.",
            "parameters": {
                "type": "object",
                "properties": {
                    "item_id": {"type": "integer"},
                    "reason": {"type": "string"},
                },
                "required": ["item_id", "reason"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "add_packing_item",
            "description": "Add an item to the trip's packing list.",
            "parameters": {
                "type": "object",
                "properties": {
                    "trip_id": {"type": "integer"},
                    "item_name": {"type": "string"},
                    "category": {"type": "string", "default": "gear"},
                    "quantity": {"type": "integer", "default": 1},
                },
                "required": ["trip_id", "item_name"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "remove_packing_item",
            "description": "Remove an item from the packing list by its packing_item_id.",
            "parameters": {
                "type": "object",
                "properties": {"packing_item_id": {"type": "integer"}},
                "required": ["packing_item_id"],
            },
        },
    },
]
