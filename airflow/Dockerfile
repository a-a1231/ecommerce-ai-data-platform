# Airflow plus dbt. dbt lives in its own virtualenv so its packages never touch Airflow's own Python.
# Build context is the repo root (see docker-compose.yaml); .dockerignore lets only the listed files in.
FROM apache/airflow:2.10.5-python3.11
COPY dbt/requirements.txt /tmp/dbt-requirements.txt
# awscrt: botocore needs it to read the host's `aws login` session (login_session in ~/.aws/config, botocore 1.40+).
RUN python -m venv /home/airflow/dbt-venv \
 && /home/airflow/dbt-venv/bin/pip install --no-cache-dir -r /tmp/dbt-requirements.txt awscrt
# Airflow's own boto3 is upgraded for the same reason; aiobotocore (deferrable operators only, unused here) pins an older botocore.
RUN pip install --no-cache-dir -U boto3 "botocore[crt]"
# aws CLI in its own venv (v1 pins botocore exactly), for checks like `aws glue get-job` inside the container.
RUN python -m venv /home/airflow/aws-venv \
 && /home/airflow/aws-venv/bin/pip install --no-cache-dir awscli awscrt \
 && ln -s /home/airflow/aws-venv/bin/aws /home/airflow/.local/bin/aws
