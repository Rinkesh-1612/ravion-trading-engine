#!/bin/bash
# Creates all Redpanda topics for Ravion V2
# Runs once at startup via redpanda-init container

set -e
BROKERS="redpanda:9092"

echo "==> Waiting for Redpanda to be ready..."
until rpk cluster info --brokers=$BROKERS > /dev/null 2>&1; do
  sleep 2
done
echo "==> Redpanda ready."

create_topic() {
  local name=$1
  local partitions=$2
  local retention_ms=$3   # -1 = keep forever (for audit streams)

  if rpk topic describe "$name" --brokers=$BROKERS > /dev/null 2>&1; then
    echo "  EXISTS: $name"
  else
    rpk topic create "$name" \
      --brokers=$BROKERS \
      --partitions=$partitions \
      --replicas=1 \
      -c retention.ms=$retention_ms \
      -c compression.type=lz4
    echo "  CREATED: $name (partitions=$partitions, retention=${retention_ms}ms)"
  fi
}

echo ""
echo "==> Creating market data topics..."
# One partition per major symbol group, lz4 compressed
# Retention: 6 hours (today's data for replay/warmup)
SIX_HOURS=21600000

create_topic "market.ticks.upstox.index"   1  $SIX_HOURS   # NIFTY, BANKNIFTY index ticks
create_topic "market.ticks.upstox.futures" 4  $SIX_HOURS   # 80 stock futures (4 partitions)
create_topic "market.ticks.upstox.options" 4  $SIX_HOURS   # Option chain ticks
create_topic "market.ticks.flattrade"      4  $SIX_HOURS   # Flattrade depth ticks

echo ""
echo "==> Creating computed data topics..."
# Retention: 7 days (bars are small, useful for replay)
SEVEN_DAYS=604800000

create_topic "market.bars"          4  $SEVEN_DAYS   # Completed 50-tick bars (all symbols)
create_topic "market.bars.options"  2  $SEVEN_DAYS   # ATM CE/PE option bars (Z-Matrix targets)
create_topic "market.physics"       4  $SEVEN_DAYS   # Physics indicators per bar
create_topic "market.regime"        1  $SEVEN_DAYS   # NIFTY market regime (single stream)
create_topic "market.iv"            1  $SEVEN_DAYS   # IV surface updates
create_topic "market.data_quality"  4  $SEVEN_DAYS   # Tick trust scores for risk/strategy gating

echo ""
echo "==> Creating signal and execution topics..."
# Retention: 30 days (audit trail)
THIRTY_DAYS=2592000000

create_topic "signals.live"         2  $THIRTY_DAYS  # All strategy signals (SIM/LIVE distinguished by payload.mode)
create_topic "executions"           2  $THIRTY_DAYS  # Order placed/filled/rejected events
create_topic "position.events"      2  $THIRTY_DAYS  # Position event log (event sourcing)
create_topic "fills"                2  $THIRTY_DAYS  # Fill confirmations from broker

echo ""
echo "==> Creating system topics..."
ONE_DAY=86400000
FOREVER=-1

create_topic "system.emergency"     1  $ONE_DAY      # Emergency halt broadcasts
create_topic "system.health"        1  $ONE_DAY      # Service heartbeats
create_topic "instruments.updates"  1  $THIRTY_DAYS  # Instrument registry changes
create_topic "strategy.events"      1  $FOREVER      # Strategy start/stop/crash (audit)
create_topic "strategy.state"       1  $ONE_DAY      # Brain state snapshots → db-writer → z_matrix_indicators
create_topic "dual_gate.history"    1  $THIRTY_DAYS  # Per-bar dual-gate context → db-writer → dual_gate_history

echo ""
echo "==> All topics created successfully."
rpk topic list --brokers=$BROKERS
