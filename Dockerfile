# Multi-stage distroless non-root container image for Borges Broker & Compactor
FROM rust:1.88-slim-bookworm AS builder
WORKDIR /src

RUN apt-get update && apt-get install -y --no-install-recommends \
    pkg-config libssl-dev ca-certificates \
    && rm -rf /var/lib/apt/lists/*

COPY Cargo.toml Cargo.lock ./
COPY crates ./crates

RUN cargo build --release --bin borges-broker

FROM gcr.io/distroless/cc-debian12:nonroot
COPY --from=builder /src/target/release/borges-broker /usr/local/bin/borges-broker

# 9092: Kafka client TLS/TCP | 9100: Prometheus /metrics & /healthz /readyz | 19100: Raft mTLS RPC
EXPOSE 9092 9100 19100

USER nonroot:nonroot
ENTRYPOINT ["/usr/local/bin/borges-broker"]
CMD ["serve", "--listen", "0.0.0.0:9092", "--metrics-listen", "0.0.0.0:9100", "--sync-s3-acks"]
