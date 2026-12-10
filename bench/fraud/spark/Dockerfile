# syntax=docker/dockerfile:1
# Multi-stage build for the T35 Spark 4.1.4 Structured Streaming fraud benchmark job.
# All base images and Maven/Iceberg artifact versions are pinned in versions.lock.

ARG MAVEN_BUILDER_IMAGE=maven:3.9.9-eclipse-temurin-21@sha256:3a4ab3276a087bf276f79cae96b1af04f53731bec53fb2e651aca79e4b10211e
ARG SPARK_IMAGE=apache/spark:4.1.4-scala2.13-java21-ubuntu@sha256:d7a09d9408dbae2a85f312d0768eacfe9f66727f56102c031f843e881bc44be5

FROM ${MAVEN_BUILDER_IMAGE} AS builder
WORKDIR /build

COPY pom.xml .
RUN mvn -B -q dependency:go-offline

COPY src ./src
RUN mvn -B test package

FROM ${SPARK_IMAGE}

# Iceberg 1.12.0 Spark 4.1 runtime and AWS S3FileIO bundle (same checksums as bench/stacks/j/Dockerfile.spark)
ARG ICEBERG_VERSION=1.12.0
ARG ICEBERG_SPARK_RUNTIME_SHA256=3123c3798af642dd537230923548e013ef41cc28b6626e5225808cf5670a0f82
ARG ICEBERG_AWS_BUNDLE_SHA256=dd7e49ffa4ac9b215bed846581991259e3aec9bb2fa08d6cec029c46cd66d957

USER root
RUN set -eu; \
    curl -fsSL "https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-4.1_2.13/${ICEBERG_VERSION}/iceberg-spark-runtime-4.1_2.13-${ICEBERG_VERSION}.jar" \
      -o "/opt/spark/jars/iceberg-spark-runtime-4.1_2.13-${ICEBERG_VERSION}.jar"; \
    echo "${ICEBERG_SPARK_RUNTIME_SHA256}  /opt/spark/jars/iceberg-spark-runtime-4.1_2.13-${ICEBERG_VERSION}.jar" | sha256sum -c -; \
    curl -fsSL "https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-aws-bundle/${ICEBERG_VERSION}/iceberg-aws-bundle-${ICEBERG_VERSION}.jar" \
      -o "/opt/spark/jars/iceberg-aws-bundle-${ICEBERG_VERSION}.jar"; \
    echo "${ICEBERG_AWS_BUNDLE_SHA256}  /opt/spark/jars/iceberg-aws-bundle-${ICEBERG_VERSION}.jar" | sha256sum -c -; \
    mkdir -p /opt/rdl-fraud /opt/spark/conf /var/log/rdl-spark /tmp/spark-checkpoints /tmp/spark-local

# Copy non-provided runtime jars (spark-sql-kafka-0-10, kafka-clients, jedis, commons-pool2, etc.),
# skipping any jar whose artifact prefix already exists in /opt/spark/jars to avoid version clashes.
COPY --from=builder /build/target/runtime-jars /tmp/runtime-jars
COPY --from=builder /build/target/fraud-spark-1.0.0.jar /opt/rdl-fraud/fraud-spark.jar
COPY conf/log4j2.properties /opt/spark/conf/log4j2.properties

RUN set -eu; \
    for jar in /tmp/runtime-jars/*.jar; do \
      base=$(basename "$jar"); \
      prefix=$(echo "$base" | sed -E 's/-[0-9].*$//'); \
      if ! ls /opt/spark/jars/"${prefix}"-[0-9]*.jar >/dev/null 2>&1; then \
        cp "$jar" /opt/spark/jars/; \
      fi; \
    done; \
    rm -rf /tmp/runtime-jars; \
    chown -R spark:spark /opt/spark/conf /opt/spark/jars /opt/rdl-fraud /var/log/rdl-spark /tmp/spark-checkpoints /tmp/spark-local

USER spark
