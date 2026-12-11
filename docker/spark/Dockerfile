# Spark dependencies for the Bronze job, matching AWS Glue 5.0 (Spark 3.5.4, Python 3.11, Java 17).
# Local image only. It has no awsglue library and no Iceberg jars (Glue provides those).
#
#   docker buildx build --platform linux/amd64 --target runtime -t edp-spark:<sha> --load -f docker/spark/Dockerfile .
#   docker buildx build --platform linux/amd64 --target test    -t edp-spark:<sha>-test --load -f docker/spark/Dockerfile .
#   docker run --rm -e CI=true edp-spark:<sha>-test

FROM python:3.11-slim-bookworm@sha256:ef56ae98435cc40d8a27020b0b32a9941515acd5840f0fba34858bb34dd362d1 AS base

ARG TARGETARCH
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-${TARGETARCH} \
    TZ=UTC \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

# JRE only: Spark brings its own jars. Debian pins only the major version (17).
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless \
    && rm -rf /var/lib/apt/lists/*

COPY docker/spark/requirements.txt /tmp/requirements.txt
RUN pip install -r /tmp/requirements.txt && rm /tmp/requirements.txt

RUN useradd --create-home --uid 10001 app
WORKDIR /app


FROM base AS test
COPY docker/spark/requirements-test.txt /tmp/requirements-test.txt
RUN pip install -r /tmp/requirements-test.txt && rm /tmp/requirements-test.txt
# Deequ, the same files the Silver job uses; the build fails if a checksum differs.
COPY vendor/ vendor/
RUN cd vendor && sha256sum -c SHA256SUMS && pip install --no-deps python/*.whl
COPY --chown=app:app pyproject.toml ./
COPY --chown=app:app glue/ glue/
COPY --chown=app:app config/ config/
COPY --chown=app:app generator/ generator/
COPY --chown=app:app tests/ tests/
USER app
CMD ["pytest", "-q", "-rs", "-p", "no:cacheprovider", "tests/test_standard_columns.py", "tests/test_silver_dq.py"]


# Last stage, so a plain `docker build` makes the runtime image.
FROM base AS runtime
COPY --chown=app:app glue/ glue/
COPY --chown=app:app config/ config/
USER app
