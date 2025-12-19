FROM python:3.11-slim

# This container is intentionally tiny: it only needs Python + kafka client.
WORKDIR /app

RUN pip install --no-cache-dir kafka-python

COPY app.py .

CMD ["python", "app.py"]
