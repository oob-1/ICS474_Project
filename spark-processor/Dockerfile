FROM python:3.11-slim

WORKDIR /opt/app

# Install Java (Spark needs a JVM) + some basic tools
RUN apt-get update && \
    apt-get install -y default-jre curl && \
    rm -rf /var/lib/apt/lists/*

# Install PySpark + Postgres driver + Pandas
RUN pip install --no-cache-dir pyspark==3.5.0 psycopg2-binary pandas

COPY spark_processor.py .

CMD ["python", "spark_processor.py"]
