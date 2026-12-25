# Flink 2.3.1 with the two SQL jars Riptide needs. Build context: pipeline/
#
# Supported combination, checked against the Flink 2.3 documentation on 2026-12-24:
#   Kafka SQL connector           flink-sql-connector-kafka 5.1.0-2.3
#   Avro + Confluent registry     flink-sql-avro-confluent-registry 2.3.1 (versioned with Flink)
# Both come from Maven Central and are verified against the SHA-1 published next to them.
FROM flink:2.3.1-scala_2.12-java17

ARG MAVEN=https://repo1.maven.org/maven2/org/apache/flink
ARG KAFKA_CONNECTOR_VERSION=5.1.0-2.3
ARG KAFKA_CONNECTOR_SHA1=233845d42da533e613f4cb15f759858481cf3bfe
ARG AVRO_REGISTRY_VERSION=2.3.1
ARG AVRO_REGISTRY_SHA1=09e7ed69df4b9e22ab01a9782baddd1013a2a522

RUN set -eux; \
    cd /opt/flink/lib; \
    kafka="flink-sql-connector-kafka-${KAFKA_CONNECTOR_VERSION}.jar"; \
    avro="flink-sql-avro-confluent-registry-${AVRO_REGISTRY_VERSION}.jar"; \
    curl -fsSL -o "$kafka" "${MAVEN}/flink-sql-connector-kafka/${KAFKA_CONNECTOR_VERSION}/$kafka"; \
    curl -fsSL -o "$avro" "${MAVEN}/flink-sql-avro-confluent-registry/${AVRO_REGISTRY_VERSION}/$avro"; \
    echo "${KAFKA_CONNECTOR_SHA1}  $kafka" | sha1sum -c -; \
    echo "${AVRO_REGISTRY_SHA1}  $avro" | sha1sum -c -

# Checkpoints go to a named volume mounted here. Creating the directory in the image, owned by
# the flink user, makes Docker initialise the volume with that ownership.
USER root
RUN mkdir -p /flink-data/checkpoints && chown -R flink:flink /flink-data
USER flink

COPY --chown=flink:flink core/schemas/ /opt/riptide/schemas/
COPY --chown=flink:flink flink/sql/ /opt/riptide/sql/
COPY --chown=flink:flink --chmod=755 flink/submit.sh /opt/riptide/submit.sh

