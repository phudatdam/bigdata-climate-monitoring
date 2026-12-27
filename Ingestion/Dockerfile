FROM python:3.11-slim-bookworm
WORKDIR /app
COPY Ingestion/requirements.txt Ingestion/requirements.txt
RUN pip install --no-cache-dir -r Ingestion/requirements.txt
COPY Ingestion Ingestion
CMD ["python", "-u", "Ingestion/scripts/run_scheduler.py"]
