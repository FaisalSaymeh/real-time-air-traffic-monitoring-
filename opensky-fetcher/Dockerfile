FROM python:3.10-slim

# Install useful tools: HTTPS + Kafka + diagnostics (ping, netcat)
RUN apt-get update && apt-get install -y \
    ca-certificates \
    curl \
    gcc \
    librdkafka-dev \
    iputils-ping \
    netcat-openbsd \
    && rm -rf /var/lib/apt/lists/*


WORKDIR /app
COPY fetch_opensky_data.py .

RUN pip install requests confluent_kafka

CMD ["python", "-u", "fetch_opensky_data.py"]
