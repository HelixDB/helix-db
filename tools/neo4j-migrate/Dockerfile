# syntax=docker/dockerfile:1.7
# Build from the repository root:
#   docker build -f tools/neo4j-migrate/Dockerfile -t helix-neo4j-migrate .

ARG RUST_IMAGE=rust:1.97.1-bookworm
ARG RUNTIME_IMAGE=gcr.io/distroless/cc-debian12:nonroot

FROM ${RUST_IMAGE} AS builder
WORKDIR /workspace
RUN apt-get update \
    && apt-get install -y --no-install-recommends build-essential ca-certificates clang cmake pkg-config \
    && rm -rf /var/lib/apt/lists/*
COPY . .
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    --mount=type=cache,target=/workspace/target \
    cargo build --locked --profile dist --package helix-neo4j-migrate \
    && cp target/dist/helix-neo4j-migrate /tmp/helix-neo4j-migrate

FROM ${RUNTIME_IMAGE}
COPY --from=builder /tmp/helix-neo4j-migrate /bin/helix-neo4j-migrate
ENV SSL_CERT_FILE=/etc/ssl/certs/ca-certificates.crt \
    LOG_JSON=true \
    RUST_LOG=info,neo4rs=warn
LABEL org.opencontainers.image.title="helix-neo4j-migrate" \
    org.opencontainers.image.description="Live Neo4j to HelixDB migration: parallel snapshot plus CDC replay." \
    org.opencontainers.image.licenses="Apache-2.0" \
    org.opencontainers.image.source="https://github.com/HelixDB/helix-db"
USER 65532:65532
ENTRYPOINT ["/bin/helix-neo4j-migrate"]
CMD ["run", "--follow"]
