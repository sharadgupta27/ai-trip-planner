"""Tool-calling agent loop against a Databricks Foundation Model API chat
endpoint. Uses the Databricks SDK's built-in OpenAI-compatible client, which
authenticates as the Databricks App's own identity — no API key/token to
configure anywhere.
"""

import json
import os
from databricks.sdk import WorkspaceClient
from .tools import TOOL_REGISTRY, TOOL_SPECS

CHAT_ENDPOINT = os.environ.get("CHAT_ENDPOINT", "databricks-meta-llama-3-3-70b-instruct")

SYSTEM_PROMPT = """You are a trip-planning assistant for the AI Trip and Outdoor \
Activity Planner. You help users build weather-aware itineraries.

Rules:
- Use search_trip_content to ground answers about destinations/attractions in \
retrieved facts instead of guessing.
- Before rescheduling or cancelling an outdoor activity, call get_weather_forecast \
for that destination/date and check it against the activity's requirements \
(min/max temp, max wind, max precipitation probability, air-quality requirement) \
from list_candidate_activities.
- Whenever you reschedule or cancel an item, ALWAYS pass a clear, specific reason \
(e.g. "Moved from 2026-08-12 14:00 to 2026-08-13 09:00: 78% chance of rain and \
25 km/h wind exceed the kayaking activity's limits.").
- After making changes, summarize what you changed and why in plain language.
- Never invent itinerary/destination/activity IDs — look them up with the list/get \
tools first.
"""

_w = WorkspaceClient()
_openai_client = _w.serving_endpoints.get_open_ai_client()


def run_agent(user_message: str, trip_id: int, history: list[dict] | None = None,
              max_tool_hops: int = 6) -> tuple[str, list[dict]]:
    """Run one turn of the agent. Returns (assistant_reply, updated_history)."""
    messages = history[:] if history else [{"role": "system", "content": SYSTEM_PROMPT}]
    messages.append({
        "role": "user",
        "content": f"[trip_id={trip_id}] {user_message}",
    })

    for _ in range(max_tool_hops):
        response = _openai_client.chat.completions.create(
            model=CHAT_ENDPOINT,
            messages=messages,
            tools=TOOL_SPECS,
            tool_choice="auto",
            temperature=0.2,
        )
        choice = response.choices[0]
        messages.append(choice.message.model_dump(exclude_none=True))

        if not choice.message.tool_calls:
            return choice.message.content, messages

        for tool_call in choice.message.tool_calls:
            fn_name = tool_call.function.name
            fn_args = json.loads(tool_call.function.arguments or "{}")
            try:
                result = TOOL_REGISTRY[fn_name](**fn_args)
            except Exception as exc:  # surface tool errors to the model so it can recover
                result = {"error": str(exc)}
            messages.append({
                "role": "tool",
                "tool_call_id": tool_call.id,
                "content": json.dumps(result, default=str),
            })

    return "I wasn't able to finish that within the allotted tool calls — try breaking the request into smaller steps.", messages
