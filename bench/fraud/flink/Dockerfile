# syntax=docker/dockerfile:1
# Multi-stage build for the T36 Flink fraud benchmark image:
#   Stage 1 (builder): compiles the Java job (Flink SQL + DataStream + Redis sink + Iceberg sink)
#                      and resolves pinned Hive 3.1.3 / Hadoop 3.3.6 client dependencies.
#   Stage 2 (runtime): Flink 2.3.1 (Java 21) with s3-fs-hadoop plugin for MinIO checkpoints,
#                      Kafka SQL connector 5.1.0-2.3, Iceberg Flink 2.3 runtime 1.12.0,
#                      Iceberg AWS S3FileIO bundle 1.12.0, and the compiled fraud-flink.jar.
ARG MAVEN_IMAGE=maven:3.9-eclipse-temurin-21@sha256:99e61abcff91a9b1333463bd8451fb18495d6eba9250ac66a338b518f8278320
ARG FLINK_IMAGE=flink:2.3.1-java21@sha256:f62753478f32e469e09e9347485ebfc0cb6e07d12f7894e5f19d423d6ddb61cc

FROM ${MAVEN_IMAGE} AS builder
WORKDIR /build

# 1. Resolve minimal Hive Metastore + Hadoop client jars for Iceberg HiveCatalog.
COPY hive-client-pom.xml ./
RUN mvn -B -f hive-client-pom.xml dependency:copy-dependencies \
      -DincludeScope=runtime \
      -DexcludeTransitive=true \
      -DoutputDirectory=/build/hive-deps

# 2. Download and SHA-256 verify pinned Flink Kafka and Iceberg runtime jars (see versions.lock).
ARG FLINK_KAFKA_SQL_SHA256=08630bfc4bf1e82cf8d65fbdb04a97967216fc44acd4215708f9a5256fd2928a
ARG ICEBERG_FLINK_SHA256=c79bbee8792b1115c321e4be99fab3fb36db0bf8fa2bba24b481e6da14416de3
ARG ICEBERG_AWS_SHA256=dd7e49ffa4ac9b215bed846581991259e3aec9bb2fa08d6cec029c46cd66d957

RUN set -eu; \
    mkdir -p /build/runtime-libs; \
    curl -fsSL "https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/5.1.0-2.3/flink-sql-connector-kafka-5.1.0-2.3.jar" \
      -o /build/runtime-libs/flink-sql-connector-kafka-5.1.0-2.3.jar; \
    echo "${FLINK_KAFKA_SQL_SHA256}  /build/runtime-libs/flink-sql-connector-kafka-5.1.0-2.3.jar" | sha256sum -c -; \
    curl -fsSL "https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-flink-runtime-2.3/1.12.0/iceberg-flink-runtime-2.3-1.12.0.jar" \
      -o /build/runtime-libs/iceberg-flink-runtime-2.3-1.12.0.jar; \
    echo "${ICEBERG_FLINK_SHA256}  /build/runtime-libs/iceberg-flink-runtime-2.3-1.12.0.jar" | sha256sum -c -; \
    curl -fsSL "https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-aws-bundle/1.12.0/iceberg-aws-bundle-1.12.0.jar" \
      -o /build/runtime-libs/iceberg-aws-bundle-1.12.0.jar; \
    echo "${ICEBERG_AWS_SHA256}  /build/runtime-libs/iceberg-aws-bundle-1.12.0.jar" | sha256sum -c -

# 3. Compile, test, and package the Flink fraud job jar.
COPY pom.xml ./
COPY src ./src
RUN mvn -B test package

FROM ${FLINK_IMAGE}

USER root
RUN set -eu; \
    mkdir -p /opt/flink/plugins/s3-fs-hadoop /opt/flink/usrlib /metrics; \
    cp /opt/flink/opt/flink-s3-fs-hadoop-2.3.1.jar /opt/flink/plugins/s3-fs-hadoop/; \
    chown -R flink:flink /opt/flink/plugins/s3-fs-hadoop /opt/flink/usrlib /metrics

COPY --from=builder /build/runtime-libs/*.jar /opt/flink/lib/
COPY --from=builder /build/hive-deps/*.jar /opt/flink/lib/
COPY --from=builder /build/target/fraud-flink.jar /opt/flink/usrlib/fraud-flink.jar

RUN chown -R flink:flink /opt/flink/lib /opt/flink/usrlib
USER flink
