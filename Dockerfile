FROM apache/airflow:2.8.1-python3.11
RUN pip install --no-cache-dir clickhouse-driver pandas anthropic pyiceberg minio groq