# Flink 1.20 (Java 17) plus the Kafka SQL connector (pinned, sha256-checked). Local only.
FROM flink:1.20-java17

# flink-sql-connector-kafka 3.4.0-1.20 from Maven Central (maven's own .sha1 is 266330f8...)
ADD --checksum=sha256:b860724fd97d7da0901bfc3859680442f4c1aa2b35ab944407558b393a1cf93e \
    --chown=flink:flink \
    https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.4.0-1.20/flink-sql-connector-kafka-3.4.0-1.20.jar \
    /opt/flink/lib/

# Iceberg sink into the Bronze lakehouse (Glue catalog, S3). iceberg-flink-runtime-1.20 and
# iceberg-aws-bundle are the same Iceberg version, 1.12.0, the newest Maven Central has for Flink 1.20.
# Hadoop client = the classes Iceberg's Flink connector loads for its Configuration (no HDFS, no
# YARN): hadoop-client-api (the API) and hadoop-client-runtime (its shaded dependencies). sha256 of
# each file was computed from Maven Central; for the two Iceberg jars Maven publishes the same sha256,
# for the two Hadoop jars the sha1 files match.
ADD --checksum=sha256:ee41221e55af021b61e485c2a22585bc8ada096c1cb81c470c832324fb0429f2 \
    --chown=flink:flink \
    https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-flink-runtime-1.20/1.12.0/iceberg-flink-runtime-1.20-1.12.0.jar \
    /opt/flink/lib/
ADD --checksum=sha256:dd7e49ffa4ac9b215bed846581991259e3aec9bb2fa08d6cec029c46cd66d957 \
    --chown=flink:flink \
    https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-aws-bundle/1.12.0/iceberg-aws-bundle-1.12.0.jar \
    /opt/flink/lib/
ADD --checksum=sha256:a964d4daa054c9615bbafb4553efbb140fa7fb9ac6f358a24393f183a5703438 \
    --chown=flink:flink \
    https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-client-api/3.4.1/hadoop-client-api-3.4.1.jar \
    /opt/flink/lib/
ADD --checksum=sha256:f6a800a159f918670db533606d33560d6c13b7e13f14eda493280ae33b9eeb2f \
    --chown=flink:flink \
    https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-client-runtime/3.4.1/hadoop-client-runtime-3.4.1.jar \
    /opt/flink/lib/

# Checkpoint folder on a named volume: the volume copies this owner on first use.
USER root
RUN mkdir -p /flink-checkpoints && chown flink:flink /flink-checkpoints
USER flink
