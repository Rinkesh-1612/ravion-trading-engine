# Ravion — Low-Latency Order-Flow Trading Engine

A real-time, event-driven trading system for Indian index options (NIFTY). Live market
ticks are ingested over WebSocket, normalised into Protobuf-typed events on a Redpanda
(Kafka) bus, turned into order-flow signals by an allocation-free Rust engine, persisted
to ClickHouse, and acted on by a Rust execution gateway that talks to broker APIs with
single-digit-millisecond trigger latency.

> **Note on scope.** This is a **curated public subset** of a larger private system. It
> contains the infrastructure and the two latency-critical Rust services
> (the indicator engine and the execution gateway) plus the shared crates and infra
> config. The proprietary trading-strategy logic and all credentials/data are **not**
> included. The full `docker-compose.yml` is kept as an architecture reference so the
> end-to-end topology is visible, even though only a subset of service source ships here.

---

## Tech stack

| Layer            | Technology                                              |
|------------------|---------------------------------------------------------|
| Engine / Gateway | **Rust** (Tokio, allocation-free hot path)              |
| Message bus      | **Redpanda** (Kafka API)                                |
| Time-series DB   | **ClickHouse** (47M+ rows of tick/bar/signal data)      |
| Cache / state    | **Valkey** (Redis API)                                  |
| Relational DB    | **PostgreSQL** (instrument registry, trade journal)     |
| Secrets          | **HashiCorp Vault** (no secret ever in source or image) |
| Wire format      | **Protobuf** (Upstox V3 feed) + typed JSON event structs|
| Broker APIs      | **Flattrade** (execution) + **Upstox** (market data)    |
| Orchestration    | **Docker** / docker-compose                             |
| UI               | **React** (research/replay dashboard — not in this subset)|

---

## Architecture

```
 Upstox WS ─▶ upstox-gateway ──[market.ticks]──▶ indicator-engine ──[market.bars]──▶ strategy-host
 (Protobuf)                                         │  (order-flow signals)               │ (private)
                                                    ▼                                     ▼
                                               ClickHouse                          trade-manager
                                                                                          │
 Flattrade WS ◀── execution-gateway ◀──────────[executions]────────────────────────────┘
   (orders)        FLAT→ENTERING→LONG
```

Every inter-service message is a versioned, typed contract — see the boundary map in
[`crates/ravion-events/src/lib.rs`](crates/ravion-events/src/lib.rs). Consumers refuse to
start against an incompatible producer `SCHEMA_VERSION`.

---

## What's in this repo

### 1. Real-time order-flow engine — `services/indicator-engine/` (Rust)

Consumes raw ticks and computes order-flow signals per symbol, allocation-free on the
per-tick path for predictable low latency:

- **60-bar volume-delta z-score** — rolling signed-volume imbalance, z-scored over a
  window ([`indicators.rs`](services/indicator-engine/src/indicators.rs)).
- **Large-trade detection** — classifies prints by size relative to the running
  distribution ([`classifier.rs`](services/indicator-engine/src/classifier.rs)).
- **Price-level sieve** — binned price-level overlays for support/resistance
  ([`price_sieve.rs`](services/indicator-engine/src/price_sieve.rs)).
- **Bar builder + symbol state machine** — the hot path
  ([`symbol_state.rs`](services/indicator-engine/src/symbol_state.rs)),
  written to ClickHouse in batches ([`clickhouse.rs`](services/indicator-engine/src/clickhouse.rs)).

A throwaway micro-benchmark drives the **exact production hot path** with 50M synthetic
ticks — see [`bench_tick.rs`](services/indicator-engine/src/bench_tick.rs):

```bash
cargo run --release --bin bench_tick   # ~5 µs / tick
```

### 2. Execution gateway — `services/execution-gateway/` (Rust)

Three concurrent Tokio tasks wired together so a price trigger reaches the order placer
in single-digit milliseconds:

- a **Kafka consumer** for order intents,
- an **order placer** (Flattrade REST), and
- a **WebSocket trigger monitor** watching live LTP.

Work is handed off over a **lock-free `crossbeam-channel`**. Positions move through a
**`FLAT → ENTERING → LONG`** state machine that eliminated phantom-position bugs, with
**tick-level trailing stops**. See
[`services/execution-gateway/src/main.rs`](services/execution-gateway/src/main.rs) and the
trigger/OCO logic in [`crates/execution-core/src/trigger.rs`](crates/execution-core/src/trigger.rs).

### 3. Shared crates — `crates/`

- **`ravion-events`** — typed Protobuf/JSON event contracts for every service boundary.
- **`execution-core`** — pure-logic execution library: trigger/OCO engine, Flattrade
  client, shared-memory IPC, golden-file tests.
- **`ravion-log`** — structured logging that mirrors to Kafka.

### 4. Infrastructure — `infra/`, `proto/`, `docker-compose.yml`

ClickHouse schema & config, Redpanda topic bootstrap, Postgres init, the Upstox V3
Protobuf schema, and an **eBPF ingress-latency probe**
([`infra/ebpf/ingress_latency.py`](infra/ebpf/ingress_latency.py)) used to measure
kernel-to-userspace receive latency on the tick path.

---

## Building

```bash
# Rust workspace (engine + gateway + crates)
cargo build --release

# Run the test suite (deterministic golden-file tests for the trigger engine)
cargo test -p execution-core

# Bring up the infra stack (Redpanda, ClickHouse, Valkey, Postgres, Vault)
cp .env.template .env        # fill in / leave blank for SIM
docker compose up redpanda clickhouse valkey postgres vault
```

## Security

No credential ever lives in source or in a container image — all secrets are fetched
from Vault at runtime (with env-var fallback for local dev). See
[`SECURITY.md`](SECURITY.md) and the `get_secret` helper in the execution gateway.
