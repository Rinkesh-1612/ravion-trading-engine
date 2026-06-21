# Ravion — Makefile (curated public subset)

.PHONY: help build test bench up-infra down ps logs health clickhouse-cli postgres-cli clean

help:
	@echo "Ravion commands:"
	@echo "  make build           - Build the Rust workspace (release)"
	@echo "  make test            - Run the execution-core test suite"
	@echo "  make bench           - Run the indicator-engine hot-path micro-benchmark"
	@echo "  make up-infra        - Start infra (Redpanda, ClickHouse, Valkey, Postgres, Vault)"
	@echo "  make down            - Stop infra"
	@echo "  make ps / logs       - Inspect containers"
	@echo "  make health          - Health-check the infra services"
	@echo "  make clean           - Stop and remove volumes (DESTRUCTIVE)"

# ── Rust ─────────────────────────────────────────────────────
build:
	cargo build --release

test:
	cargo test -p execution-core

bench:
	cargo run --release --bin bench_tick

# ── Infra lifecycle ──────────────────────────────────────────
up-infra:
	docker compose up -d redpanda clickhouse valkey postgres vault

down:
	docker compose down

ps:
	docker compose ps

logs:
	docker compose logs -f --tail=50

# ── Health checks ────────────────────────────────────────────
health:
	@echo "=== Redpanda ==="
	@docker exec ravion-v2-redpanda rpk cluster info --brokers=redpanda:9092 2>/dev/null | head -5 || echo "  DOWN"
	@echo "=== ClickHouse ==="
	@docker exec ravion-v2-clickhouse wget -qO- 'http://127.0.0.1:8123/ping' || echo "  DOWN"
	@echo "=== Postgres ==="
	@docker exec ravion-v2-postgres pg_isready -U ravion -d ravion 2>/dev/null || echo "  DOWN"

# ── Database access ──────────────────────────────────────────
clickhouse-cli:
	docker exec -it ravion-v2-clickhouse clickhouse-client --user=ravion --database=ravion

postgres-cli:
	docker exec -it ravion-v2-postgres psql -U ravion -d ravion

# ── Cleanup (DESTRUCTIVE) ────────────────────────────────────
clean:
	@echo "WARNING: This will delete all data volumes."
	@read -p "Type 'yes' to confirm: " confirm && [ "$$confirm" = "yes" ] || exit 1
	docker compose down -v
