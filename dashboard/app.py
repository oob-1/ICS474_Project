import os
import psycopg2
import pandas as pd
import streamlit as st

# 1) DB connection settings (in docker-compose these are env vars)
DB_HOST = os.getenv("DB_HOST", "postgres")
DB_USER = os.getenv("DB_USER", "ics474")
DB_PASSWORD = os.getenv("DB_PASSWORD", "ics474")
DB_NAME = os.getenv("DB_NAME", "sensordb")


def get_connection():
    """Create a new Postgres connection."""
    return psycopg2.connect(
        host=DB_HOST,
        user=DB_USER,
        password=DB_PASSWORD,
        dbname=DB_NAME,
    )


# 2) Data loaders (cached so Streamlit doesn't hammer Postgres)

@st.cache_data(ttl=10)
def load_buildings():
    """Find all buildings that appear in ANY of our tables."""
    conn = get_connection()

    # UNION gives distinct buildings across the pipeline outputs.
    df = pd.read_sql(
        """
        SELECT building FROM building_metrics
        UNION
        SELECT building FROM air_quality_metrics
        ORDER BY building
        """,
        conn,
    )

    conn.close()
    return df["building"].tolist()


@st.cache_data(ttl=5)
def load_temp_metrics(building: str) -> pd.DataFrame:
    """Load last 200 aggregated temperature/humidity windows for a building."""
    conn = get_connection()
    df = pd.read_sql(
        """
        SELECT window_start, window_end,
               avg_temperature, avg_humidity,
               max_temperature, min_temperature
        FROM building_metrics
        WHERE building = %s
        ORDER BY window_start DESC
        LIMIT 200
        """,
        conn,
        params=(building,),
    )
    conn.close()
    return df


@st.cache_data(ttl=5)
def load_air_quality_metrics(building: str) -> pd.DataFrame:
    """Load last 200 aggregated air-quality windows for a building."""
    conn = get_connection()
    df = pd.read_sql(
        """
        SELECT window_start, window_end,
               avg_co2_ppm, avg_pm25_ugm3,
               max_co2_ppm, max_pm25_ugm3
        FROM air_quality_metrics
        WHERE building = %s
        ORDER BY window_start DESC
        LIMIT 200
        """,
        conn,
        params=(building,),
    )
    conn.close()
    return df


# 3) Streamlit UI

def main():
    st.title("Real-Time Building Monitoring Dashboard")

    st.caption(
        "Pipeline outputs: Temperature/Humidity metrics, Air-Quality metrics"
    )

    buildings = load_buildings()
    if not buildings:
        st.warning("No data yet. Wait a bit for the stream to start.")
        st.info("Tip: run `docker compose up --build` and watch the container logs.")
        return

    building = st.selectbox("Select building", buildings)

    tab1, tab2 = st.tabs([
        "Temperature & Humidity",
        "Air Quality (Bonus)",
    ])

    # Tab 1: Temperature/Humidity
    with tab1:
        df = load_temp_metrics(building)

        st.subheader(f"Latest temperature/humidity metrics for {building}")
        st.dataframe(df, use_container_width=True)

        if not df.empty:
            st.subheader("Average temperature over time")
            st.line_chart(df.set_index("window_start")["avg_temperature"])

            st.subheader("Average humidity over time")
            st.line_chart(df.set_index("window_start")["avg_humidity"])
        else:
            st.info("No temperature/humidity data for this building yet.")

    # Tab 2: Air Quality
    with tab2:
        df_air = load_air_quality_metrics(building)

        st.subheader(f"Latest air-quality metrics for {building}")
        st.dataframe(df_air, use_container_width=True)

        if not df_air.empty:
            st.subheader("Average CO₂ (ppm) over time")
            st.line_chart(df_air.set_index("window_start")["avg_co2_ppm"])

            st.subheader("Average PM2.5 (µg/m³) over time")
            st.line_chart(df_air.set_index("window_start")["avg_pm25_ugm3"])
        else:
            st.info("No air-quality data yet (make sure the airq-streamer is running).")


if __name__ == "__main__":
    main()
