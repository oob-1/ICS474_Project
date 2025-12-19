"""

This container is the "brain" of the pipeline.

It does two streaming jobs at the same time:
1) Read temperature/humidity events from Kafka topic `sensor_readings`
2) Read air-quality events from Kafka topic
"""

from __future__ import annotations

import os

import pandas as pd
import psycopg2
from psycopg2.extras import execute_values

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import (
    from_json,
    col,
    window,
    avg,
    max as max_,
    min as min_,
    lit,
    to_timestamp,
)
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
)


# 1) Configuration (Kafka + Postgres)

# Kafka broker hostname inside docker-compose network
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")

# Two topics = two independent sources 
TEMP_TOPIC = os.getenv("TEMP_TOPIC", "sensor_readings")
AIR_TOPIC = os.getenv("AIR_TOPIC", "air_quality_readings")

# Postgres connection details (also inside docker-compose network)
POSTGRES_HOST = os.getenv("POSTGRES_HOST", "postgres")
POSTGRES_DB = os.getenv("POSTGRES_DB", "sensordb")
POSTGRES_USER = os.getenv("POSTGRES_USER", "ics474")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "ics474")



def get_pg_conn():
    """Create a new Postgres connection."""
    return psycopg2.connect(
        host=POSTGRES_HOST,
        dbname=POSTGRES_DB,
        user=POSTGRES_USER,
        password=POSTGRES_PASSWORD,
    )


# 2) Spark session

spark = (
    SparkSession.builder
    .appName("ICS474-StreamingProcessor")
    # Kafka connector
    .config(
        "spark.jars.packages",
        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0",
    )
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


# 3) Define schemas for each source topic

# Source #1 schema: temperature + humidity events
sensor_schema = StructType([
    StructField("device_id", StringType(), True),
    StructField("timestamp", StringType(), True),  # ISO string
    StructField("temperature", DoubleType(), True),
    StructField("humidity", DoubleType(), True),
    StructField("location", StringType(), True),
])

# Source #2 schema: air quality events
air_schema = StructType([
    StructField("device_id", StringType(), True),
    StructField("timestamp", StringType(), True),
    StructField("co2_ppm", DoubleType(), True),
    StructField("pm25_ugm3", DoubleType(), True),
    StructField("location", StringType(), True),
])


# 4) Helper: read a Kafka topic as a streaming DataFrame

def read_kafka_topic(topic: str) -> DataFrame:
    """Read a Kafka topic into a streaming DataFrame."""
    return (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", topic)
        .option("startingOffsets", "latest")
        .load()
    )


# 5) Helper: UPSERT a micro-batch into Postgres

def upsert_dataframe(
    pdf: pd.DataFrame,
    table: str,
    insert_cols: list[str],
    conflict_cols: list[str],
    update_cols: list[str],
) -> None:
    """Upsert a pandas DataFrame to Postgres using execute_values.

    - insert_cols: the column order we will insert
    - conflict_cols: unique key columns
    - update_cols: columns updated when conflict happens
    """

    if pdf.empty:
        return

    # Convert pandas rows -> list[tuple] in the exact insert column order
    values = [tuple(row[c] for c in insert_cols) for _, row in pdf.iterrows()]

    insert_cols_sql = ", ".join(insert_cols)
    conflict_cols_sql = ", ".join(conflict_cols)
    update_set_sql = ", ".join([f"{c} = EXCLUDED.{c}" for c in update_cols])

    sql = f"""
        INSERT INTO {table} ({insert_cols_sql})
        VALUES %s
        ON CONFLICT ({conflict_cols_sql})
        DO UPDATE SET {update_set_sql}
    """

    conn = get_pg_conn()
    try:
        with conn.cursor() as cur:
            execute_values(cur, sql, values)
        conn.commit()
    finally:
        conn.close()


# 6) STREAM #1: Temperature/Humidity -> building_metrics

raw_temp = read_kafka_topic(TEMP_TOPIC)

# Kafka value is bytes so cast to string and parse JSON into columns.
parsed_temp = (
    raw_temp.selectExpr("CAST(value AS STRING) AS json_str")
    .select(from_json(col("json_str"), sensor_schema).alias("data"))
    .select(
        col("data.device_id").alias("device_id"),
        col("data.temperature").alias("temperature"),
        col("data.humidity").alias("humidity"),
        col("data.location").alias("building"),
        # Parse ISO timestamp string into Spark timestamp
        to_timestamp(col("data.timestamp")).alias("event_time"),
    )
)

# Windowed aggregation per building
windowed_temp = (
    parsed_temp
    .withWatermark("event_time", "2 minutes")
    .groupBy(
        col("building"),
        window(col("event_time"), "1 minute"),
    )
    .agg(
        avg("temperature").alias("avg_temperature"),
        avg("humidity").alias("avg_humidity"),
        max_("temperature").alias("max_temperature"),
        min_("temperature").alias("min_temperature"),
    )
)

result_temp = windowed_temp.select(
    col("building"),
    col("window.start").alias("window_start"),
    col("window.end").alias("window_end"),
    col("avg_temperature"),
    col("avg_humidity"),
    col("max_temperature"),
    col("min_temperature"),
)


def write_building_metrics(batch_df: DataFrame, batch_id: int) -> None:
    """foreachBatch sink for building_metrics."""
    if batch_df.rdd.isEmpty():
        return

    pdf = batch_df.toPandas()

    upsert_dataframe(
        pdf=pdf,
        table="building_metrics",
        insert_cols=[
            "building",
            "window_start",
            "window_end",
            "avg_temperature",
            "avg_humidity",
            "max_temperature",
            "min_temperature",
        ],
        conflict_cols=["building", "window_start", "window_end"],
        update_cols=[
            "avg_temperature",
            "avg_humidity",
            "max_temperature",
            "min_temperature",
        ],
    )


query_building_metrics = (
    result_temp.writeStream
    # `update` is correct for windowed aggregations (Spark updates windows as data arrives)
    .outputMode("update")
    .foreachBatch(write_building_metrics)
    .option("checkpointLocation", "/tmp/checkpoints/building_metrics")
    .start()
)


# 7) STREAM #2: Air-quality -> air_quality_metrics

raw_air = read_kafka_topic(AIR_TOPIC)

parsed_air = (
    raw_air.selectExpr("CAST(value AS STRING) AS json_str")
    .select(from_json(col("json_str"), air_schema).alias("data"))
    .select(
        col("data.device_id").alias("device_id"),
        col("data.co2_ppm").alias("co2_ppm"),
        col("data.pm25_ugm3").alias("pm25_ugm3"),
        col("data.location").alias("building"),
        to_timestamp(col("data.timestamp")).alias("event_time"),
    )
)

windowed_air = (
    parsed_air
    .withWatermark("event_time", "2 minutes")
    .groupBy(
        col("building"),
        window(col("event_time"), "1 minute"),
    )
    .agg(
        avg("co2_ppm").alias("avg_co2_ppm"),
        avg("pm25_ugm3").alias("avg_pm25_ugm3"),
        max_("co2_ppm").alias("max_co2_ppm"),
        max_("pm25_ugm3").alias("max_pm25_ugm3"),
    )
)

result_air = windowed_air.select(
    col("building"),
    col("window.start").alias("window_start"),
    col("window.end").alias("window_end"),
    col("avg_co2_ppm"),
    col("avg_pm25_ugm3"),
    col("max_co2_ppm"),
    col("max_pm25_ugm3"),
)


def write_air_quality_metrics(batch_df: DataFrame, batch_id: int) -> None:
    """foreachBatch sink for air_quality_metrics."""
    if batch_df.rdd.isEmpty():
        return

    pdf = batch_df.toPandas()

    upsert_dataframe(
        pdf=pdf,
        table="air_quality_metrics",
        insert_cols=[
            "building",
            "window_start",
            "window_end",
            "avg_co2_ppm",
            "avg_pm25_ugm3",
            "max_co2_ppm",
            "max_pm25_ugm3",
        ],
        conflict_cols=["building", "window_start", "window_end"],
        update_cols=[
            "avg_co2_ppm",
            "avg_pm25_ugm3",
            "max_co2_ppm",
            "max_pm25_ugm3",
        ],
    )


query_air_quality_metrics = (
    result_air.writeStream
    .outputMode("update")
    .foreachBatch(write_air_quality_metrics)
    .option("checkpointLocation", "/tmp/checkpoints/air_quality_metrics")
    .start()
)



# 9) Keep the container running as long as ANY stream is running
print("Streaming queries started:")
print(f"- building_metrics (topic: {TEMP_TOPIC})")
print(f"- air_quality_metrics (topic: {AIR_TOPIC})")
print("- sensor_alerts")

spark.streams.awaitAnyTermination()
