# Airflow plus dbt. dbt lives in its own virtualenv so its packages never touch Airflow's own Python.
# Build context is the repo root (see docker-compose.yaml); .dockerignore lets only the listed files in.
FROM apache/airflow:2.10.5-python3.11
COPY dbt/requirements.txt /tmp/dbt-requirements.txt
RUN python -m venv /home/airflow/dbt-venv \
 && /home/airflow/dbt-venv/bin/pip install --no-cache-dir -r /tmp/dbt-requirements.txt
