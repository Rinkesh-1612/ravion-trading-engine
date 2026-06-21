-- Ravion V2 ClickHouse Schema
-- All tables use ReplacingMergeTree or MergeTree with TTL for auto-cleanup
-- Partitioned by day for efficient pruning

CREATE DATABASE IF NOT EXISTS ravion;

-- ============================================================
-- RAW TICKS — From Upstox WebSocket V3
-- Hot: last 2 days in memory, cold: Parquet on disk
-- ============================================================
CREATE TABLE IF NOT EXISTS ravion.ticks (
    ts              DateTime64(9, 'Asia/Kolkata'),   -- nanosecond precision
    symbol          LowCardinality(String),
    instrument_key  String,
    exchange        LowCardinality(String),
    instrument_type LowCardinality(String),
    ltp             Float64,
    ltq             Int64,
    ltt             Int64,
    volume          Int64,
    avg_price       Float64,
    open            Float64,
    high            Float64,
    low             Float64,
    close           Float64,
    oi              Int64,
    total_buy_qty   Int64,
    total_sell_qty  Int64,
    bid1_price      Float64,
    bid1_qty        Int64,
    bid2_price      Float64,
    bid2_qty        Int64,
    bid3_price      Float64,
    bid3_qty        Int64,
    bid4_price      Float64,
    bid4_qty        Int64,
    bid5_price      Float64,
    bid5_qty        Int64,
    ask1_price      Float64,
    ask1_qty        Int64,
    ask2_price      Float64,
    ask2_qty        Int64,
    ask3_price      Float64,
    ask3_qty        Int64,
    ask4_price      Float64,
    ask4_qty        Int64,
    ask5_price      Float64,
    ask5_qty        Int64,
    trace_id        String                           -- propagated from ingestion
) ENGINE = MergeTree()
PARTITION BY toDate(ts)
ORDER BY (symbol, ts)
TTL toDate(ts) + INTERVAL 15 DAY
SETTINGS index_granularity = 8192;


-- ============================================================
-- BARS — 50-tick bars + all indicators from indicator-engine
-- Single table replacing the old split tick_bars + physics tables.
-- ============================================================
CREATE TABLE IF NOT EXISTS ravion.bars (
    trace_id            String,
    ts                  DateTime64(3, 'Asia/Kolkata'),
    symbol              LowCardinality(String),
    -- OHLCV
    open                Float64,
    high                Float64,
    low                 Float64,
    close               Float64,
    volume              Float64,
    net_delta           Float64,
    tick_count          Int32,
    -- Indicators
    trend_angle         Float64,
    vector              LowCardinality(String),   -- GREEN | RED | GREY
    cvd_rolling         Float64,
    cvd_momentum        Float64,
    cvd_momentum_color  LowCardinality(String),
    cvd_zscore          Float64,
    lookback_target     Float64,
    whale_ratio         Float64,
    structure_high      Float64,
    structure_low       Float64,
    -- Average trade size (drives the ATS panel on the frontend)
    ats_live            Float64 DEFAULT 0,
    ats_baseline        Float64 DEFAULT 0,
    -- Σ(bar_whale_delta) over the 20-gross-Z FIFO window (V1 whale.net_delta parity)
    whale_net_delta_window  Float64 DEFAULT 0,
    -- ATM Delta Dashboard + Unified Retail Stress (URS)
    -- See ravion_events::Bar for full documentation.
    atm_call_retail_delta   Float64 DEFAULT 0,
    atm_call_whale_delta    Float64 DEFAULT 0,
    atm_put_retail_delta    Float64 DEFAULT 0,
    atm_put_whale_delta     Float64 DEFAULT 0,
    urs_score               Float64 DEFAULT 0,
    urs_signal              LowCardinality(String) DEFAULT 'NEUTRAL',
    -- Rolling 3-bar high/low for NIFTY future breakout trigger
    bar_3_high              Float64 DEFAULT 0,
    bar_3_low               Float64 DEFAULT 0,
    ad_z                    Float64 DEFAULT 0
) ENGINE = MergeTree()
PARTITION BY toDate(ts)
ORDER BY (symbol, ts)
TTL toDate(ts) + INTERVAL 30 DAY
SETTINGS index_granularity = 8192;

-- ============================================================
-- MIGRATION: ADD URS COLUMNS TO EXISTING bars TABLE
-- These ALTER TABLE statements are idempotent (IF NOT EXISTS).
-- Run manually on a live system: docker exec -i ravion-clickhouse clickhouse-client < this_file
-- On a fresh deploy the CREATE TABLE above already includes them.
-- ============================================================
ALTER TABLE ravion.bars ADD COLUMN IF NOT EXISTS atm_call_retail_delta   Float64 DEFAULT 0;
ALTER TABLE ravion.bars ADD COLUMN IF NOT EXISTS atm_call_whale_delta    Float64 DEFAULT 0;
ALTER TABLE ravion.bars ADD COLUMN IF NOT EXISTS atm_put_retail_delta    Float64 DEFAULT 0;
ALTER TABLE ravion.bars ADD COLUMN IF NOT EXISTS atm_put_whale_delta     Float64 DEFAULT 0;
ALTER TABLE ravion.bars ADD COLUMN IF NOT EXISTS urs_score               Float64 DEFAULT 0;
ALTER TABLE ravion.bars ADD COLUMN IF NOT EXISTS urs_signal              LowCardinality(String) DEFAULT 'NEUTRAL';
ALTER TABLE ravion.bars ADD COLUMN IF NOT EXISTS bar_3_high              Float64 DEFAULT 0;
ALTER TABLE ravion.bars ADD COLUMN IF NOT EXISTS bar_3_low               Float64 DEFAULT 0;


-- ============================================================
-- OPTION_BARS — Per-strike 50-tick option bars (ATM CE/PE for Z-Matrix)
-- Populated by options-intelligence via market.bars.options → db-writer.
-- ============================================================
CREATE TABLE IF NOT EXISTS ravion.option_bars (
    ts                  DateTime64(3, 'Asia/Kolkata'),
    strategy_id         LowCardinality(String),     -- e.g. 'z_matrix'
    role                LowCardinality(String),     -- TARGET_CE | TARGET_PE
    underlying          LowCardinality(String),     -- NIFTY | BANKNIFTY
    instrument_key      String,
    trading_symbol      String,
    strike_price        Float64,
    bar_open            Float64,
    bar_high            Float64,
    bar_low             Float64,
    bar_close           Float64,
    tick_count          Int32,
    trend_angle         Float64,
    structure_high      Float64,
    structure_low       Float64,
    bar_3_high          Float64,
    -- Delta fields: populated by options-intelligence for URS computation
    bar_retail_delta    Float64 DEFAULT 0,
    bar_whale_delta     Float64 DEFAULT 0
) ENGINE = MergeTree()
PARTITION BY toDate(ts)
ORDER BY (instrument_key, ts)
TTL toDate(ts) + INTERVAL 30 DAY
SETTINGS index_granularity = 8192;

-- Migration: add delta columns to existing option_bars table
ALTER TABLE ravion.option_bars ADD COLUMN IF NOT EXISTS bar_retail_delta Float64 DEFAULT 0;
ALTER TABLE ravion.option_bars ADD COLUMN IF NOT EXISTS bar_whale_delta  Float64 DEFAULT 0;


-- ============================================================
-- SIGNALS — Every signal emitted by any strategy
-- ============================================================
CREATE TABLE IF NOT EXISTS ravion.signals (
    ts                  DateTime64(9, 'Asia/Kolkata'),
    trace_id            String,
    strategy_id         LowCardinality(String),
    symbol              LowCardinality(String),
    direction           LowCardinality(String),  -- BULLISH, BEARISH, EXIT
    signal_type         LowCardinality(String),
    conviction          Float64,
    trend_angle         Float64,
    cvd_force           Float64,
    underlying_price    Float64,
    regime              LowCardinality(String),
    is_shadow           Bool,
    metadata            String                   -- JSON
) ENGINE = MergeTree()
PARTITION BY toDate(ts)
ORDER BY (strategy_id, ts)
TTL toDate(ts) + INTERVAL 365 DAY
SETTINGS index_granularity = 8192;


-- ============================================================
-- ORDERS — Every order placed (paper or live)
-- ============================================================
CREATE TABLE IF NOT EXISTS ravion.orders (
    ts                  DateTime64(9, 'Asia/Kolkata'),
    trace_id            String,
    order_id            String,
    strategy_id         LowCardinality(String),
    symbol              String,
    underlying          LowCardinality(String),
    exchange            LowCardinality(String),
    side                LowCardinality(String),  -- BUY, SELL
    order_type          LowCardinality(String),  -- LIMIT, MARKET, SL
    product             LowCardinality(String),  -- NRML, MIS
    quantity            Int32,
    price               Float64,
    trigger_price       Float64,
    status              LowCardinality(String),  -- PENDING, OPEN, FILLED, REJECTED, CANCELLED
    fill_price          Float64,
    fill_qty            Int32,
    broker_order_id     String,
    rejection_reason    String,
    -- Latency microscope
    t0_tick_ns          Int64,
    t1_signal_ns        Int64,
    t2_gateway_ns       Int64,
    t3_broker_ack_ns    Int64,
    t4_fill_ns          Int64,
    mode                LowCardinality(String)   -- SIM, LIVE, REPLAY
) ENGINE = ReplacingMergeTree(ts)
PARTITION BY toDate(ts)
ORDER BY (order_id, ts)
TTL toDate(ts) + INTERVAL 365 DAY
SETTINGS index_granularity = 8192;


-- ============================================================
-- TRADES — Completed round-trips (entry + exit paired)
-- ============================================================
CREATE TABLE IF NOT EXISTS ravion.trades (
    trade_id            String,
    trace_id            String,
    strategy_id         LowCardinality(String),
    symbol              String,
    underlying          LowCardinality(String),
    direction           LowCardinality(String),
    entry_time          DateTime64(9, 'Asia/Kolkata'),
    exit_time           DateTime64(9, 'Asia/Kolkata'),
    entry_price         Float64,
    exit_price          Float64,
    quantity            Int32,
    pnl_points          Float64,
    pnl_rupees          Float64,
    exit_reason         LowCardinality(String),  -- SL_HIT, TARGET_HIT, TIME_STOP, MANUAL, EOD
    entry_conviction    Float64,
    entry_angle         Float64,
    entry_cvd_force     Float64,
    entry_regime        LowCardinality(String),
    mode                LowCardinality(String)
) ENGINE = MergeTree()
PARTITION BY toDate(entry_time)
ORDER BY (strategy_id, entry_time)
TTL toDate(entry_time) + INTERVAL 365 DAY
SETTINGS index_granularity = 8192;


-- ============================================================
-- POSITION EVENTS — Event-sourced position log
-- Source of truth for all position state
-- ============================================================
CREATE TABLE IF NOT EXISTS ravion.position_events (
    ts              DateTime64(9, 'Asia/Kolkata'),
    trace_id        String,
    event_id        String,
    strategy_id     LowCardinality(String),
    event_type      LowCardinality(String),  -- ORDER_PLACED, ORDER_FILLED, SL_TRIGGERED,
                                             -- TARGET_HIT, TIME_STOP, EXTERNALLY_CLOSED
    symbol          String,
    side            LowCardinality(String),
    quantity        Int32,
    price           Float64,
    order_id        String,
    metadata        String                   -- JSON for any extra fields
) ENGINE = MergeTree()
PARTITION BY toDate(ts)
ORDER BY (strategy_id, ts)
TTL toDate(ts) + INTERVAL 90 DAY
SETTINGS index_granularity = 8192;


-- ============================================================
-- CALIBRATION — Daily per-stock calibration data
-- ============================================================
CREATE TABLE IF NOT EXISTS ravion.calibration (
    date                Date,
    symbol              LowCardinality(String),
    adv                 Float64,
    volatility_scalar   Float64,
    angle_threshold_p75 Float64,
    angle_threshold_p90 Float64,
    avg_bar_duration_s  Float64
) ENGINE = ReplacingMergeTree(date)
PARTITION BY toYYYYMM(date)
ORDER BY (date, symbol)
SETTINGS index_granularity = 8192;


-- ============================================================
-- STRATEGY PERFORMANCE — Daily summary per strategy
-- ============================================================
CREATE TABLE IF NOT EXISTS ravion.strategy_performance (
    date            Date,
    strategy_id     LowCardinality(String),
    mode            LowCardinality(String),
    total_signals   Int32,
    total_trades    Int32,
    winning_trades  Int32,
    losing_trades   Int32,
    gross_pnl       Float64,
    max_drawdown    Float64,
    win_rate        Float32,
    avg_hold_bars   Float32
) ENGINE = ReplacingMergeTree(date)
PARTITION BY toYYYYMM(date)
ORDER BY (date, strategy_id)
SETTINGS index_granularity = 8192;


-- ============================================================
-- MATERIALIZED VIEWS — Auto-aggregated, zero application code
-- ============================================================

-- 1-minute OHLCV bars (auto-built from raw ticks)
CREATE MATERIALIZED VIEW IF NOT EXISTS ravion.bars_1m
ENGINE = MergeTree()
PARTITION BY toDate(ts)
ORDER BY (symbol, ts)
TTL toDate(ts) + INTERVAL 30 DAY
AS SELECT
    toStartOfMinute(ts)     AS ts,
    symbol,
    argMin(ltp, ts)         AS open,
    max(ltp)                AS high,
    min(ltp)                AS low,
    argMax(ltp, ts)         AS close,
    sum(ltq)                AS volume
FROM ravion.ticks
GROUP BY symbol, toStartOfMinute(ts);

-- 5-minute OHLCV bars
CREATE MATERIALIZED VIEW IF NOT EXISTS ravion.bars_5m
ENGINE = MergeTree()
PARTITION BY toDate(ts)
ORDER BY (symbol, ts)
TTL toDate(ts) + INTERVAL 60 DAY
AS SELECT
    toStartOfFiveMinutes(ts) AS ts,
    symbol,
    argMin(ltp, ts)          AS open,
    max(ltp)                 AS high,
    min(ltp)                 AS low,
    argMax(ltp, ts)          AS close,
    sum(ltq)                 AS volume
FROM ravion.ticks
GROUP BY symbol, toStartOfFiveMinutes(ts);

-- ── depth_ticks ───────────────────────────────────────────────────────────────
-- Durable capture of the Flattrade option depth stream (market.ticks.flattrade).
-- This is the FOUNDATION for honest replay/backtest: the live option book the
-- execution-gateway crosses against was previously held in RAM and discarded.
-- One row per depth tick, time-ordered per instrument so replay can reconstruct
-- the book at decision_time + broker_latency and model real slippage.
-- Mirrors the DepthTick event (crates/ravion-events) field-for-field.
CREATE TABLE IF NOT EXISTS ravion.depth_ticks (
    ts                 DateTime64(9, 'Asia/Kolkata'),   -- from ts_ns
    schema_version     UInt16,
    trace_id           String,
    source             LowCardinality(String),
    exchange           LowCardinality(String),
    flattrade_token    String,
    instrument_key     String,
    symbol             LowCardinality(String),
    ltp                Float64,
    volume             Float64,
    bid1_price Float64, bid1_qty Int64, ask1_price Float64, ask1_qty Int64,
    bid2_price Float64, bid2_qty Int64, ask2_price Float64, ask2_qty Int64,
    bid3_price Float64, bid3_qty Int64, ask3_price Float64, ask3_qty Int64,
    bid4_price Float64, bid4_qty Int64, ask4_price Float64, ask4_qty Int64,
    bid5_price Float64, bid5_qty Int64, ask5_price Float64, ask5_qty Int64,
    total_bid_qty      Int64,
    total_ask_qty      Int64,
    bid_ask_imbalance  Float64
) ENGINE = MergeTree()
PARTITION BY toDate(ts)
ORDER BY (instrument_key, ts)
TTL toDate(ts) + INTERVAL 30 DAY   -- tune up for longer backtest windows
SETTINGS index_granularity = 8192;

-- ── iv_velocity ───────────────────────────────────────────────────────────────
-- ATM straddle IV and its rate of change (IV-points per minute, signed).
-- Written by option-chain on every chain refresh. Feeds the dashboard's
-- "Nifty IV velocity" pane and is available as a feature for validation.
CREATE TABLE IF NOT EXISTS ravion.iv_velocity (
    ts           DateTime64(3, 'Asia/Kolkata'),
    underlying   LowCardinality(String),
    spot         Float64,
    atm_iv       Float64,
    ce_iv        Float64,
    pe_iv        Float64,
    iv_velocity  Float64
) ENGINE = MergeTree()
PARTITION BY toDate(ts)
ORDER BY (underlying, ts)
TTL toDate(ts) + INTERVAL 60 DAY
SETTINGS index_granularity = 8192;

-- ── alpha_ci ──────────────────────────────────────────────────────────────────
-- Run history of the "Alpha CI" edge audit (scripts/alpha_ci.py). One row per
-- signal × horizon × run, so we can chart whether each signal's forward-return
-- edge is holding, decaying, or newly emerging over time.
CREATE TABLE IF NOT EXISTS ravion.alpha_ci (
    run_ts        DateTime,
    signal        LowCardinality(String),
    horizon       UInt16,
    n             UInt32,
    edge_pts      Float64,
    hit_pct       Float64,
    t_stat        Float64,
    verdict       LowCardinality(String),   -- EDGE | weak | noise
    lookback_days UInt16,
    window_from   String,
    window_to     String
) ENGINE = MergeTree()
ORDER BY (signal, horizon, run_ts)
TTL run_ts + INTERVAL 365 DAY;


-- ── option_chain_history ──────────────────────────────────────────────────────
-- Full-strike option chain snapshot written by option-chain service every poll
-- (default every 5 s, active-band strikes only: ATM ± 12 strikes).
-- Primary use: replay engine looks up real option LTPs at fill / exit time
-- instead of the 150-pt proxy; also feeds the dashboard's IV surface history.
--
-- Column layout mirrors write_to_clickhouse() in services/option-chain/main.py.
-- Replay queries: SELECT ts, ce_ltp, pe_ltp, spot, strike, ce_iv, pe_iv …
CREATE TABLE IF NOT EXISTS ravion.option_chain_history (
    ts          DateTime64(3, 'Asia/Kolkata'),
    expiry      String,                          -- e.g. '2026-06-10'
    strike      Float64,
    spot        Float64,
    -- Call leg
    ce_key      String,
    ce_ltp      Float64,
    ce_bid      Float64,
    ce_ask      Float64,
    ce_oi       Float64,
    ce_volume   Float64,
    ce_iv       Float64,
    ce_delta    Float64,
    -- Put leg
    pe_key      String,
    pe_ltp      Float64,
    pe_bid      Float64,
    pe_ask      Float64,
    pe_oi       Float64,
    pe_volume   Float64,
    pe_iv       Float64,
    pe_delta    Float64
) ENGINE = MergeTree()
PARTITION BY toDate(ts)
ORDER BY (expiry, strike, ts)
TTL toDate(ts) + INTERVAL 90 DAY
SETTINGS index_granularity = 8192;


-- ── z_matrix_indicators ──────────────────────────────────────────────────────
-- Strategy-host brain state snapshots → db-writer.
CREATE TABLE IF NOT EXISTS ravion.z_matrix_indicators
(
    ts DateTime64(3, 'Asia/Kolkata'),
    strategy_id LowCardinality(String),
    position LowCardinality(String),
    regime LowCardinality(String),
    trend_angle Float64,
    cvd_zscore Float64,
    ce_angle Float64,
    pe_angle Float64,
    ce_ltp Float64,
    pe_ltp Float64,
    ce_3bar_high Float64,
    pe_3bar_high Float64,
    bullish_bars Int32,
    bearish_bars Int32,
    wpr Float64,
    whale_net_delta Float64,
    trapped_mass Float64,
    oco_ce_trigger Float64,
    oco_pe_trigger Float64,
    active_sl Float64,
    peak_ltp Float64,
    ad_z Float64 DEFAULT 0
) ENGINE = MergeTree()
PARTITION BY toYYYYMMDD(ts)
ORDER BY (strategy_id, ts)
SETTINGS index_granularity = 8192;

-- Alter existing tables to include ad_z (idempotent migrations)
ALTER TABLE ravion.bars ADD COLUMN IF NOT EXISTS ad_z Float64 DEFAULT 0;
ALTER TABLE ravion.z_matrix_indicators ADD COLUMN IF NOT EXISTS ad_z Float64 DEFAULT 0;

