"""AI Trip and Outdoor Activity Planner — Databricks App frontend (Streamlit).

Deployed as a Databricks App (see app.yaml). Gives users:
  - a trip/destination browser
  - a day-by-day itinerary view
  - a packing list view
  - a chat panel wired to the tool-calling agent in agent/agent.py
"""

import streamlit as st
from agent import db
from agent.agent import run_agent

st.set_page_config(page_title="AI Trip & Outdoor Activity Planner", layout="wide")
st.title("AI Trip & Outdoor Activity Planner")

# ---------------------------------------------------------------------------
# Trip selector
# ---------------------------------------------------------------------------

trips = db.query("SELECT trip_id, trip_name, start_date, end_date, status FROM trip_planner.trips ORDER BY start_date DESC")

if not trips:
    st.info("No trips yet. Insert a row into trip_planner.trips to get started (see Instructions.md Step 3).")
    st.stop()

trip_labels = {f"{t['trip_name']} ({t['start_date']} → {t['end_date']})": t["trip_id"] for t in trips}
selected_label = st.sidebar.selectbox("Trip", list(trip_labels.keys()))
trip_id = trip_labels[selected_label]

tab_itinerary, tab_destinations, tab_packing, tab_chat = st.tabs(
    ["Itinerary", "Destinations", "Packing List", "Ask the Agent"]
)

# ---------------------------------------------------------------------------
# Itinerary tab
# ---------------------------------------------------------------------------

with tab_itinerary:
    items = db.query(
        """
        SELECT i.item_id, d.name AS destination, a.name AS activity, i.day_date,
               i.start_time, i.end_time, i.status, i.notes
        FROM trip_planner.itinerary_items i
        JOIN trip_planner.destinations d ON d.destination_id = i.destination_id
        LEFT JOIN trip_planner.activities a ON a.activity_id = i.activity_id
        WHERE i.trip_id = %s AND i.status != 'cancelled'
        ORDER BY i.day_date, i.start_time
        """,
        (trip_id,),
    )
    if items:
        st.dataframe(items, use_container_width=True, hide_index=True)
    else:
        st.write("No itinerary items yet — ask the agent to build one in the chat tab.")

    with st.expander("Recent agent changes & explanations"):
        changes = db.query(
            """
            SELECT change_type, reason, created_at
            FROM trip_planner.itinerary_change_log
            WHERE trip_id = %s
            ORDER BY created_at DESC
            LIMIT 20
            """,
            (trip_id,),
        )
        for c in changes:
            st.write(f"**{c['change_type']}** — {c['reason']}  \n_{c['created_at']}_")

# ---------------------------------------------------------------------------
# Destinations tab
# ---------------------------------------------------------------------------

with tab_destinations:
    destinations = db.query(
        "SELECT destination_id, name, country, description FROM trip_planner.destinations WHERE trip_id = %s",
        (trip_id,),
    )
    for d in destinations:
        st.subheader(f"{d['name']} ({d['country'] or 'unknown'})")
        st.write(d["description"] or "_No description yet — run notebooks/03_fetch_wikimedia_content.py._")

# ---------------------------------------------------------------------------
# Packing list tab
# ---------------------------------------------------------------------------

with tab_packing:
    packing = db.query(
        "SELECT packing_item_id, item_name, category, quantity, packed FROM trip_planner.packing_items WHERE trip_id = %s ORDER BY category, item_name",
        (trip_id,),
    )
    for item in packing:
        checked = st.checkbox(
            f"{item['item_name']} ({item['category']}) x{item['quantity']}",
            value=item["packed"],
            key=f"pack_{item['packing_item_id']}",
        )
        if checked != item["packed"]:
            db.execute(
                "UPDATE trip_planner.packing_items SET packed = %s WHERE packing_item_id = %s",
                (checked, item["packing_item_id"]),
            )

# ---------------------------------------------------------------------------
# Chat tab — the agent
# ---------------------------------------------------------------------------

with tab_chat:
    history_key = f"chat_history_{trip_id}"
    if history_key not in st.session_state:
        st.session_state[history_key] = None

    for msg in (st.session_state.get(f"display_{history_key}") or []):
        with st.chat_message(msg["role"]):
            st.write(msg["content"])

    user_input = st.chat_input("Ask the agent to plan, reschedule, or pack for this trip...")
    if user_input:
        display_history = st.session_state.get(f"display_{history_key}") or []
        display_history.append({"role": "user", "content": user_input})

        with st.spinner("Thinking..."):
            reply, updated_messages = run_agent(
                user_input, trip_id, history=st.session_state[history_key]
            )
        st.session_state[history_key] = updated_messages
        display_history.append({"role": "assistant", "content": reply})
        st.session_state[f"display_{history_key}"] = display_history
        st.rerun()
