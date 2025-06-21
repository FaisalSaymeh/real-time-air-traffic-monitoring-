import streamlit as st
import pandas as pd
import pydeck as pdk
from confluent_kafka import Consumer
import json
import time
import datetime
import psycopg2
import altair as alt 

st.set_page_config(page_title="Air Traffic Dashboard", layout="wide")
st.title("✈️ Real-Time Air Traffic Dashboard (via Kafka)")

# --- User Input: Record Count ---
st.markdown("### 🔢 Choose Number of Aircraft Records to Load")
st.info(
    "Select how many real-time aircraft records you want to load. "
    "Higher numbers give deeper insight but may affect performance."
)

row_limit = st.number_input(
    "Enter number of aircraft records to load (max 15,000)",
    max_value=15000,
    value=100,
    step=50,
    format="%d"
)

if row_limit >= 2000:
    st.warning("⚠️ High data volume may affect performance on slower devices.")

# --- Kafka Consumer Config ---
KAFKA_CONFIG = {
    'bootstrap.servers': 'kafka:9092',
    'group.id': 'streamlit-dashboard',
    'auto.offset.reset': 'latest'
}

@st.cache_resource
def get_kafka_consumer():
    consumer = Consumer(KAFKA_CONFIG)
    consumer.subscribe(['processed-aircraft-data'])
    return consumer

@st.cache_data(ttl=60, show_spinner=False)
def read_kafka_messages(limit=100, timeout=3.0):
    consumer = get_kafka_consumer()
    records = []
    start = time.time()
    seen_icao24 = set()

    while len(records) < limit and time.time() - start < timeout:
        msg = consumer.poll(0.2)
        if msg is None or msg.error():
            continue
        try:
            data = json.loads(msg.value().decode('utf-8'))
            icao = data.get("icao24")
            if icao and icao not in seen_icao24:
                records.append(data)
                seen_icao24.add(icao)
        except Exception as e:
            st.warning(f"Error parsing message: {e}")
    return pd.DataFrame(records)

# --- Load Live Aircraft Data ---
df_aircraft = read_kafka_messages(limit=row_limit)
st.markdown(f"🛰️ Displaying `{len(df_aircraft)}` aircraft")

# --- Load Aircraft Data from Kafka ---
st.subheader("📡 Live Aircraft Data (from Kafka)")
df_aircraft = read_kafka_messages(limit=row_limit)

# 🕓 Last update timestamp
current_time = datetime.datetime.now()
st.markdown(f"🕓 **Last Update:** {current_time.strftime('%H:%M:%S')}")

# ⚠️ Handle empty data with retry option
if df_aircraft.empty:
    st.error("⚠️ No aircraft data received in the last attempt.")

    if 'disable_auto_refresh' not in st.session_state:
        st.session_state.disable_auto_refresh = False

    col1, col2 = st.columns([1, 2])
    with col1:
        if st.button("❌ Stop Auto-Refresh"):
            st.session_state.disable_auto_refresh = True
    with col2:
        if not st.session_state.disable_auto_refresh:
            with st.empty():
                for i in range(10, 0, -1):
                    st.info(f"🔁 Retrying in {i} seconds... (Click 'Stop' to cancel)")
                    time.sleep(1)
                st.rerun()
else:
    st.session_state.disable_auto_refresh = False  # Reset if data returns

    # ✅ Show Table
    st.dataframe(df_aircraft, use_container_width=True)

# 🗺️ Aircraft Map
st.subheader("🗺️ Aircraft Positions Map")

# Assume df_aircraft is already defined and loaded

if "lat" in df_aircraft.columns and "lon" in df_aircraft.columns:
    df_aircraft = df_aircraft.rename(columns={"lat": "latitude", "lon": "longitude"})

if "latitude" in df_aircraft.columns and "longitude" in df_aircraft.columns:
    # Filter out invalid positions
    map_data = df_aircraft.dropna(subset=["latitude", "longitude"])

    # Ensure 'alert_type' exists to avoid KeyError
    if "alert_type" not in df_aircraft.columns:
        df_aircraft["alert_type"] = None

    # Create alert dataframe
    df_alerts = df_aircraft[df_aircraft["alert_type"].notna()]

    # Define RGBA color logic for alerts (red) and normal (green)
    def get_color(row):
        return [255, 0, 0, 160] if pd.notnull(row["alert_type"]) else [0, 150, 0, 160]

    # Apply color logic to full aircraft dataframe
    df_aircraft["color"] = df_aircraft.apply(get_color, axis=1)

    # Assign color values to map_data subset
    map_data["color"] = df_aircraft["color"]

    # Pydeck visualization
    st.pydeck_chart(pdk.Deck(
        map_style='mapbox://styles/mapbox/dark-v10',
        initial_view_state=pdk.ViewState(
            latitude=map_data["latitude"].mean(),
            longitude=map_data["longitude"].mean(),
            zoom=4,
            pitch=40,
        ),
        layers=[
            pdk.Layer(
                "ScatterplotLayer",
                data=map_data,
                get_position='[longitude, latitude]',
                get_color='color',
                get_radius=20000,
                pickable=True,
                auto_highlight=True,
            ),
        ],
        tooltip={
            "html": "<b>Callsign:</b> {callsign}<br/>"
                    "<b>Altitude:</b> {altitude} m<br/>"
                    "<b>Velocity:</b> {velocity} km/h<br/>"
                    "<b>Alert Type:</b> {alert_type}<br/>"
                    "<b>Phase:</b> {flight_phase}",
            "style": {"backgroundColor": "white", "color": "black"}
        }
    ))

else:
    st.warning("⚠️ No valid position data available to render map.")


# --- Alert Analytics Based on Current Map Data ---
st.header("📈 Alert Analytics (Based on Displayed Aircraft)")

df_alerts = df_aircraft[df_aircraft["alert_type"].notna()]

if not df_alerts.empty:
    col1, col2 = st.columns(2)

    with col1:
        st.subheader("🔔 Alert Type Count")
        alert_counts = df_alerts["alert_type"].value_counts().reset_index()
        alert_counts.columns = ["Alert Type", "Count"]

        chart = alt.Chart(alert_counts).mark_bar(color="#f45b69").encode(
            x=alt.X("Count:Q", title="Number of Alerts"),
            y=alt.Y("Alert Type:N", sort='-x', title=None),
            tooltip=["Alert Type", "Count"]
        ).properties(width=300, height=300)

        st.altair_chart(chart, use_container_width=True)

    with col2:
        st.subheader("🌍 Top Zones (by Alert)")
        if "zone" in df_alerts.columns:
            top_zones = df_alerts["zone"].dropna().value_counts().head(10).reset_index()
            top_zones.columns = ["Zone", "Count"]

            max_count = int(top_zones["Count"].max())
            x_max = max(5, max_count + 1)

            chart_zones = alt.Chart(top_zones).mark_bar(color="#1f77b4").encode(
                x=alt.X("Count:Q",
                        title="Number of Alerts",
                        axis=alt.Axis(format="d", tickCount=min(x_max, 10)),
                        scale=alt.Scale(domain=[0, x_max])),
                y=alt.Y("Zone:N", sort='-x', title=None),
                tooltip=["Zone", "Count"]
            ).properties(width=300, height=300)

            st.altair_chart(chart_zones, use_container_width=True)
        else:
            st.info("No zone data available.")
else:
    st.info("No alerts in the currently loaded aircraft.")


# ---  Heatmap by Region ---

st.subheader("🌎 Heatmap by Region")

continent = st.selectbox("Select a Region", [
    "Global", "North America", "South America", "Europe", "Africa", "Asia", "Oceania"
])

continent_bounds = {
    "Global": (-90, 90, -180, 180),
    "North America": (15, 72, -170, -50),
    "South America": (-60, 15, -90, -30),
    "Europe": (35, 70, -25, 45),
    "Africa": (-35, 37, -20, 55),
    "Asia": (5, 80, 40, 180),
    "Oceania": (-50, 10, 110, 180)
}

lat_min, lat_max, lon_min, lon_max = continent_bounds[continent]

df_heatmap = df_aircraft[
    df_aircraft["latitude"].between(lat_min, lat_max) &
    df_aircraft["longitude"].between(lon_min, lon_max)
]

if not df_heatmap.empty:
    st.subheader(f"🔥 Aircraft Density: {continent}")
    st.markdown("""
    **Heatmap Intensity Legend**  
    🟦 Low density → 🟨 Moderate → 🔴 High density  
    (Color varies with aircraft concentration in that region)
    """)

    heatmap_layer = pdk.Layer(
        "HeatmapLayer",
        data=df_heatmap,
        get_position='[longitude, latitude]',
        aggregation="MEAN",
        radiusPixels=60,
    )

    st.pydeck_chart(pdk.Deck(
        map_style="mapbox://styles/mapbox/satellite-streets-v11",
        initial_view_state=pdk.ViewState(
            latitude=df_heatmap["latitude"].mean(),
            longitude=df_heatmap["longitude"].mean(),
            zoom=3,
            pitch=40,
        ),
        layers=[heatmap_layer],
    ))
else:
    st.warning(f"No aircraft found in {continent} region.")


# --- Anomaly Visualizer Section ---
st.header("🚨 Anomaly Visualizer (Z-Score & DBSCAN)")

@st.cache_data(ttl=60)
def load_statistical_anomalies():
    try:
        conn = psycopg2.connect(
            host="timescaledb",
            port=5432,
            database="air_traffic",
            user="postgres",
            password="postgres"
        )
        query = """
            SELECT icao24, callsign, lat, lon, altitude, velocity,
                   anomaly_type, z_score, cluster_id, timestamp
            FROM statistical_anomalies
            WHERE lat IS NOT NULL AND lon IS NOT NULL
            ORDER BY timestamp DESC
            LIMIT %s;
        """
        df = pd.read_sql(query, conn, params=(row_limit,))
        conn.close()
        return df
    except Exception as e:
        st.error(f"Failed to load anomalies: {e}")
        return pd.DataFrame()

df_anomalies = load_statistical_anomalies()

st.subheader("📍 Select Anomaly Type")

# Ensure both types are shown even if not present
all_anomaly_types = ["z_score_velocity", "trajectory_dbscan"]
selected_type = st.radio("Anomaly Type", options=all_anomaly_types, horizontal=True)

# Filter selected type
df_filtered = df_anomalies[df_anomalies["anomaly_type"] == selected_type]

if df_filtered.empty:
    st.warning(f"No `{selected_type}` anomalies available in the current dataset.")
else:
    # Color logic
    def get_color(row):
        if row["anomaly_type"] == "z_score_velocity":
            intensity = min(255, int(abs(row["z_score"] or 0) * 30))
            return [255, 255 - intensity, 0, 160]  # yellow to red
        elif row["anomaly_type"] == "trajectory_dbscan":
            return [0, 0, 255, 160] if row["cluster_id"] == -1 else [0, 255, 0, 100]
        else:
            return [128, 128, 128, 100]

    df_filtered["color"] = df_filtered.apply(get_color, axis=1)

    st.subheader(f"🗺️ {selected_type.replace('_', ' ').title()} Map")

    if selected_type == "z_score_velocity":
        st.markdown("""
        ### 🧭 Z-Score Color Legend  
        - 🟡 **Low Z-Score** → Less unusual velocity  
        - 🟠 **Moderate Z-Score** → Noticeable deviation  
        - 🔴 **High Z-Score** → Strong anomaly  
        _(Color: Yellow → Red based on z-score severity)_
        """)


    anomaly_layer = pdk.Layer(
        "ScatterplotLayer",
        data=df_filtered,
        get_position='[lon, lat]',
        get_color='color',
        get_radius=40000,
        radius_scale=0.2,
        radius_min_pixels=3,
        pickable=True,
        auto_highlight=True
    )

    st.pydeck_chart(pdk.Deck(
        map_style="mapbox://styles/mapbox/light-v10",
        initial_view_state=pdk.ViewState(
            latitude=df_filtered["lat"].mean(),
            longitude=df_filtered["lon"].mean(),
            zoom=3,
            pitch=50
        ),
        layers=[anomaly_layer],
        tooltip={
            "html": "<b>Callsign:</b> {callsign}<br/>"
                    "<b>Altitude:</b> {altitude} m<br/>"
                    "<b>Velocity:</b> {velocity} km/h<br/>"
                    "<b>Z-Score:</b> {z_score}<br/>"
                    "<b>Cluster ID:</b> {cluster_id}<br/>"
                    "<b>Type:</b> {anomaly_type}",
            "style": {"color": "white", "backgroundColor": "#111"}
        }
    ))

    # ---  Detailed Anomaly Table ---
    st.subheader("📋 Detailed Anomaly Table")

    display_cols = ["callsign", "icao24", "altitude", "velocity", "z_score", "cluster_id", "anomaly_type", "timestamp"]
    df_display = df_filtered[display_cols]

    df_display = df_display.drop_duplicates(subset=["icao24", "anomaly_type", "z_score", "cluster_id"])
    df_display = df_display.sort_values(by="timestamp", ascending=False)

    st.markdown(f"### 🔢 Unique Anomalies Shown: `{len(df_display)}`")
    st.dataframe(df_display, use_container_width=True)







# --- Aircraft Analytics Section ---
st.header("✈️ Aircraft Behavior Analytics")

# Time range selector
st.subheader("⏳ Select Time Range")

time_range = st.selectbox(
    "Show data from the last...",
    ["5 minutes", "15 minutes", "30 minutes", "1 hour", "6 hours", "12 hours"],
    index=2
)

time_range_map = {
    "5 minutes": 5 * 60,
    "15 minutes": 15 * 60,
    "30 minutes": 30 * 60,
    "1 hour": 60 * 60,
    "6 hours": 6 * 60 * 60,
    "12 hours": 12 * 60 * 60
}

seconds = time_range_map[time_range]

# Load from DB using selected time range
@st.cache_data(ttl=60)
def load_recent_processed_data(seconds):
    try:
        conn = psycopg2.connect(
            host="timescaledb",
            port=5432,
            database="air_traffic",
            user="postgres",
            password="postgres"
        )
        query = """
            SELECT velocity, flight_phase
            FROM processed_aircraft_data
            WHERE velocity IS NOT NULL AND flight_phase IS NOT NULL
              AND timestamp >= EXTRACT(EPOCH FROM now()) - %s
            ORDER BY timestamp DESC;
        """
        df = pd.read_sql(query, conn, params=(seconds,))
        conn.close()
        return df
    except Exception as e:
        st.error(f"Could not load aircraft data: {e}")
        return pd.DataFrame()

df_stats_raw = load_recent_processed_data(seconds)

# If we got valid data, apply filters and plot
if not df_stats_raw.empty:
    st.subheader("🧰 Analytics Filters")

    # Phase filter
    phases = sorted(df_stats_raw["flight_phase"].dropna().unique().tolist())
    selected_phases = st.multiselect("Select Flight Phases", phases, default=phases)

    # Velocity range slider
    min_vel = int(df_stats_raw["velocity"].min())
    max_vel = int(df_stats_raw["velocity"].max())
    velocity_range = st.slider("Velocity Range (km/h)", min_value=min_vel, max_value=max_vel, value=(min_vel, max_vel))

    # Apply filters
    df_stats = df_stats_raw[
        (df_stats_raw["flight_phase"].isin(selected_phases)) &
        (df_stats_raw["velocity"].between(*velocity_range))
    ]

    col1, col2 = st.columns(2)

    with col1:
        st.subheader("📊 Speed Distribution (km/h)")
        hist = alt.Chart(df_stats).mark_bar(color="#3fb68b").encode(
            alt.X("velocity:Q", bin=alt.Bin(maxbins=20), title="Velocity (km/h)"),
            alt.Y("count():Q", title="Number of Aircraft"),
            tooltip=["count()"]
        ).properties(width=300, height=300)

        st.altair_chart(hist, use_container_width=True)

    with col2:
        st.subheader("🛫 Flight Phase Distribution")
        phase_counts = df_stats["flight_phase"].value_counts().reset_index()
        phase_counts.columns = ["Flight Phase", "Count"]

        phase_chart = alt.Chart(phase_counts).mark_bar(color="#ffd166").encode(
            x=alt.X("Count:Q", title="Number of Aircraft"),
            y=alt.Y("Flight Phase:N", sort='-x', title=None),
            tooltip=["Flight Phase", "Count"]
        ).properties(width=300, height=300)

        st.altair_chart(phase_chart, use_container_width=True)

else:
    st.info("No recent processed aircraft data available.")







