FROM python:3.11-slim-bookworm AS processor

ENV DEBIAN_FRONTEND=noninteractive \
    JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 \
    PATH="/usr/lib/jvm/java-17-openjdk-amd64/bin:${PATH}" \
    PYTHONUNBUFFERED=1

RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /workspace
COPY processing/requirements.txt /workspace/processing/requirements.txt
RUN pip install --no-cache-dir -r /workspace/processing/requirements.txt
COPY processing /workspace/processing
COPY Ingestion/__init__.py /workspace/Ingestion/__init__.py
COPY Ingestion/utils/__init__.py /workspace/Ingestion/utils/__init__.py
COPY Ingestion/utils/locations.py /workspace/Ingestion/utils/locations.py
COPY Ingestion/utils/partitioning.py /workspace/Ingestion/utils/partitioning.py

CMD ["python", "-m", "processing.streaming.streaming_flow"]

# Same code plus the Kafka/MongoDB clients that the streaming benchmark harness uses.
FROM processor AS benchmark
RUN pip install --no-cache-dir confluent-kafka==2.13.2 pymongo==4.10.1

# Last stage = default target, so the services build the plain processor image.
FROM processor
