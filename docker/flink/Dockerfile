# Flink 1.20 (Java 17) plus the Kafka SQL connector (pinned, sha256-checked). Local only.
FROM flink:1.20-java17

# flink-sql-connector-kafka 3.4.0-1.20 from Maven Central (maven's own .sha1 is 266330f8...)
ADD --checksum=sha256:b860724fd97d7da0901bfc3859680442f4c1aa2b35ab944407558b393a1cf93e \
    --chown=flink:flink \
    https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.4.0-1.20/flink-sql-connector-kafka-3.4.0-1.20.jar \
    /opt/flink/lib/

# Checkpoint folder on a named volume: the volume copies this owner on first use.
USER root
RUN mkdir -p /flink-checkpoints && chown flink:flink /flink-checkpoints
USER flink
