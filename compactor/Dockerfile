# Multi-stage Dockerfile for rdl-compactor (isolated from main workspace).
# Base image digests are pinned to match versions.lock.
ARG COMPACTOR_BUILDER_IMAGE=rust:1-slim-bookworm@sha256:e7e97f5b70b6b2ddad4aa07a235d2cf56863618ea254483aebf9e93fbac6f3bc
ARG COMPACTOR_RUNTIME_IMAGE=debian:bookworm-slim@sha256:e67eeead736ff7bbe258ef088bff683635c561b1fcfefad0806c1df4ab49ce0e

FROM ${COMPACTOR_BUILDER_IMAGE} AS builder

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        ca-certificates \
        git \
        pkg-config \
        libssl-dev \
        cmake \
        g++ \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY rust-toolchain.toml ./
RUN rustup toolchain install nightly-2026-03-05 --profile minimal --no-self-update

COPY Cargo.toml Cargo.lock ./
COPY src ./src

RUN cargo build --release --locked --bin rdl-compactor

FROM ${COMPACTOR_RUNTIME_IMAGE} AS runtime

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --uid 10001 --create-home compactor

COPY --from=builder /app/target/release/rdl-compactor /usr/local/bin/rdl-compactor

USER compactor

ENTRYPOINT ["rdl-compactor"]
CMD ["daemon"]
