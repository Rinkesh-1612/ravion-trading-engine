# Build context: /home/trader/Ravion-V2  (workspace root)
FROM rust:1.90-slim-bookworm AS builder

WORKDIR /build

RUN apt-get update && apt-get install -y --no-install-recommends \
    cmake build-essential pkg-config \
    libssl-dev libcurl4-openssl-dev \
    libsasl2-dev zlib1g-dev \
    && rm -rf /var/lib/apt/lists/*

COPY Cargo.toml ./
COPY crates ./crates
COPY services/execution-gateway/Cargo.toml services/execution-gateway/Cargo.toml
COPY services/execution-gateway/src        services/execution-gateway/src

RUN for svc in log-server upstox-gateway indicator-engine flattrade-gateway replay-engine db-writer; do \
      mkdir -p services/$svc/src && \
      printf '[package]\nname="%s"\nversion="0.1.0"\nedition="2021"\n' "$svc" > services/$svc/Cargo.toml && \
      echo 'fn main(){}' > services/$svc/src/main.rs; \
    done

RUN cargo build --release -p execution-gateway

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates libssl3 && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY --from=builder /build/target/release/execution-gateway /app/execution-gateway
RUN mkdir -p /app/logs
ENV LOG_LEVEL=info
ENV TZ=Asia/Kolkata
# Write to both stdout (docker logs) AND a daily log file readable from the host
CMD ["sh", "-c", "exec /app/execution-gateway 2>&1 | tee -a /app/logs/execution-$(date +%Y-%m-%d).log"]
