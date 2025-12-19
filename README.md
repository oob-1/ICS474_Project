# ICS474 Real-Time IoT Streaming Pipeline

This project builds an end-to-end real-time pipeline that simulates IoT sensor data, streams it through Kafka, processes it using Spark Structured Streaming, stores aggregated results in PostgreSQL, and visualizes them in a Streamlit dashboard.

---

## Team
- Student 1: **Basim Alasmari** — **202154710** — Section **2**
- Student 2: **Khalid Alshahrani** — **202012200** — Section **2**

---

## Tech Stack
- Docker + Docker Compose  
- Kafka (Zookeeper + Broker)
- Spark Structured Streaming (PySpark)
- PostgreSQL
- Streamlit

---

## Services
- **data-streamer** → generates temperature/humidity events → Kafka topic `sensor_readings`
- **airq-streamer** → generates CO₂/PM2.5 events → Kafka topic `air_quality_readings`
- **spark-processor** → reads from Kafka, performs windowed aggregations, writes to Postgres
- **db (PostgreSQL)** → stores aggregated metrics
- **dashboard (Streamlit)** → visualizes stored metrics

---

## Prerequisites
- Docker installed  
Check:
```bash
docker --version
docker compose version
```

---

## How to Run
From the project root:
```bash
docker compose up --build
```

Stop:
```bash
docker compose down
```

Reset database (removes volumes):
```bash
docker compose down -v
docker compose up --build
```

---

## Dashboard
Open in browser:
- http://localhost:8501

