/// ravion-events — typed event contracts for every inter-service boundary.
///
/// Every Kafka message is one of these structs. `SCHEMA_VERSION` is bumped on
/// breaking changes — consumers call `check_version()` at startup and refuse
/// to run against an incompatible producer version.
///
/// Boundary map:
///   upstox-gateway    →[market.ticks.upstox.*]→   indicator-engine     : Tick
///   flattrade-gateway →[market.ticks.flattrade]→  options-intelligence  : DepthTick
///   indicator-engine  →[market.bars]→              strategy-host        : Bar
///   strategy-host     →[signals.*]→                trade-manager        : Signal
///   trade-manager     →[executions]→               execution-gateway    : OrderIntent
///   execution-gateway →[fills]→                    pnl-service          : Fill
///   pnl-service       →[position.events]→          all consumers        : PositionEvent
///   emergency-service →[system.emergency]→         all consumers        : EmergencyEvent

use serde::{Deserialize, Serialize};
use serde_json::Value;

pub const SCHEMA_VERSION: u16 = 1;

// ── Tick ────────────────────────────────────────────────────────────────────
/// Raw market tick from Upstox WebSocket V3.
/// upstox-gateway → indicator-engine
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Tick {
    #[serde(default)] pub schema_version:  u16,
    pub trace_id:        String,
    pub ts_ns:           i64,
    pub instrument_key:  String,
    pub symbol:          String,
    pub instrument_type: String,
    pub exchange:        String,
    pub ltp:             f64,
    pub ltq:             f64,
    pub ltt:             i64,
    pub volume:          f64,
    pub oi:              f64,
    pub total_buy_qty:   f64,
    pub total_sell_qty:  f64,
    pub bid1_price: f64, pub bid1_qty: i64,
    pub ask1_price: f64, pub ask1_qty: i64,
    pub bid2_price: f64, pub bid2_qty: i64,
    pub ask2_price: f64, pub ask2_qty: i64,
    pub bid3_price: f64, pub bid3_qty: i64,
    pub ask3_price: f64, pub ask3_qty: i64,
    pub bid4_price: f64, pub bid4_qty: i64,
    pub ask4_price: f64, pub ask4_qty: i64,
    pub bid5_price: f64, pub bid5_qty: i64,
    pub ask5_price: f64, pub ask5_qty: i64,
}

// ── DepthTick ────────────────────────────────────────────────────────────────
/// Option depth tick from Flattrade WebSocket.
/// flattrade-gateway → options-intelligence
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct DepthTick {
    #[serde(default)] pub schema_version:  u16,
    pub trace_id:        String,
    pub ts_ns:           i64,
    pub source:          String,
    pub exchange:        String,
    pub flattrade_token: String,
    pub instrument_key:  String,
    pub symbol:          String,
    pub ltp:             f64,
    pub volume:          f64,
    // Level 1
    pub bid1_price: f64, pub bid1_qty: i64,
    pub ask1_price: f64, pub ask1_qty: i64,
    // Levels 2-5 (default 0 — flattrade only sends L1, upstox sends L5)
    #[serde(default)] pub bid2_price: f64, #[serde(default)] pub bid2_qty: i64,
    #[serde(default)] pub ask2_price: f64, #[serde(default)] pub ask2_qty: i64,
    #[serde(default)] pub bid3_price: f64, #[serde(default)] pub bid3_qty: i64,
    #[serde(default)] pub ask3_price: f64, #[serde(default)] pub ask3_qty: i64,
    #[serde(default)] pub bid4_price: f64, #[serde(default)] pub bid4_qty: i64,
    #[serde(default)] pub ask4_price: f64, #[serde(default)] pub ask4_qty: i64,
    #[serde(default)] pub bid5_price: f64, #[serde(default)] pub bid5_qty: i64,
    #[serde(default)] pub ask5_price: f64, #[serde(default)] pub ask5_qty: i64,
    // Derived (pre-computed by gateway for frontend efficiency)
    #[serde(default)] pub total_bid_qty: i64,
    #[serde(default)] pub total_ask_qty: i64,
    #[serde(default)] pub bid_ask_imbalance: f64,  // 0-100, >50 = bid dominant
}

// ── Bar ──────────────────────────────────────────────────────────────────────
/// 50-tick OHLCV bar + all indicators.
/// indicator-engine → strategy-host
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Bar {
    #[serde(default)] pub schema_version:     u16,
    pub trace_id:           String,
    pub symbol:             String,
    pub timestamp:          f64,
    pub open:               f64,
    pub high:               f64,
    pub low:                f64,
    pub close:              f64,
    pub volume:             f64,
    pub net_delta:          f64,
    pub tick_count:         u32,
    pub trend_angle:        f64,
    pub vector:             String,
    pub cvd_rolling:        f64,
    pub cvd_momentum:       f64,
    pub cvd_momentum_color: String,
    pub cvd_zscore:         f64,
    pub lookback_target:    f64,
    pub whale_ratio:        f64,
    pub structure_high:     f64,
    pub structure_low:      f64,
    #[serde(default)] pub atr:             f64,
    #[serde(default)] pub iv_rank:         f64,
    #[serde(default)] pub zscore_warmed:   bool,  // false until 20 bars seen (H8 warmup guard)
    #[serde(default)] pub wpr:              f64,
    #[serde(default)] pub whale_net_delta:  f64,
    #[serde(default)] pub bar_whale_vol:    f64,
    #[serde(default)] pub bar_retail_vol:   f64,
    #[serde(default)] pub bar_retail_delta: f64,
    #[serde(default)] pub bar_rhs:          f64,
    #[serde(default)] pub rhs_score:        f64,
    #[serde(default)] pub net_z:            f64,
    #[serde(default)] pub avg_rhs:          f64,
    #[serde(default)] pub whale_bias:       i8,
    #[serde(default)] pub whale_conviction: f64,
    #[serde(default)] pub dg_inception_ts:  f64,
    #[serde(default)] pub dg_inception_dir: String,
    #[serde(default)] pub dg_p_anchor:      f64,
    #[serde(default)] pub dg_trapped_mass:  f64,
    // Average trade size — live (3s window) vs baseline (15min SMA).
    // whale_ratio = ats_live / ats_baseline. Frontend draws both as separate lines.
    #[serde(default)] pub ats_live:         f64,
    #[serde(default)] pub ats_baseline:     f64,
    // Σ(bar_whale_delta) across the same 20-gross-Z FIFO window as net_z / avg_rhs.
    // V1's z_matrix_base._compute_z_force_window publishes this as `whale.net_delta`.
    // The per-bar value lives in `whale_net_delta`; this is the window-summed version.
    #[serde(default)] pub whale_net_delta_window: f64,
    // V1 upstox_cvd_indicators parity
    #[serde(default)] pub cvd_cumulative:    f64,
    #[serde(default)] pub cvd_open:          f64,
    #[serde(default)] pub cvd_high:          f64,
    #[serde(default)] pub cvd_low:           f64,
    #[serde(default)] pub cvd_close:         f64,
    #[serde(default)] pub cvd_mid_band:      f64,
    #[serde(default)] pub cvd_upper_band:    f64,
    #[serde(default)] pub cvd_lower_band:    f64,
    #[serde(default)] pub cvd_zscore_signal: String,

    // ── ATM Delta Dashboard + Unified Retail Stress (URS) ────────────────────
    // Published on every NIFTY FUTURE bar close.
    // Options source: market.bars.options (ATM_CE / ATM_PE roles from options-intelligence).
    //
    // Sign convention:
    //   atm_call_retail_delta: positive = retail buying calls (bullish FOMO)
    //   atm_put_retail_delta:  positive = retail buying puts  (bearish panic)
    //   URS formula: future_retail_delta + call_retail_delta×0.5 − put_retail_delta×0.5
    //   (0.5 = ATM option delta, equalises lot-size physics between future and options)
    //
    // Threshold: |URS| > 40,000 (normal) / 100,000 (Tuesday expiry day).
    //   urs_signal == "CALL_ENTRY" → all retail in panic (look for 3-bar-high break)
    //   urs_signal == "PUT_ENTRY"  → all retail in FOMO  (look for 3-bar-low break)
    #[serde(default)] pub atm_call_retail_delta: f64,
    #[serde(default)] pub atm_call_whale_delta:  f64,
    #[serde(default)] pub atm_put_retail_delta:  f64,
    #[serde(default)] pub atm_put_whale_delta:   f64,
    #[serde(default)] pub urs_score:             f64,
    #[serde(default)] pub urs_signal:            String,  // NEUTRAL | CALL_ENTRY | PUT_ENTRY

    // Rolling 3-bar high/low for NIFTY future (breakout trigger for URS signals).
    // bar_3_high = max(last 3 bar highs), bar_3_low = min(last 3 bar lows).
    #[serde(default)] pub bar_3_high: f64,
    #[serde(default)] pub bar_3_low:  f64,
    #[serde(default)] pub ad_z:        f64,
}

// ── Signal ───────────────────────────────────────────────────────────────────
/// Strategy signal. Python strategy-host serialises this — field names must match.
/// strategy-host → trade-manager
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Signal {
    #[serde(default)] pub schema_version: u16,
    pub strategy_id:    String,
    pub mode:           String,
    pub signal:         String,
    pub entry_reason:   String,
    pub exit_reason:    String,
    pub bar_ts:         f64,
    pub symbol:         String,
    pub close:          f64,
    pub trend_angle:    f64,
    pub cvd_momentum:   f64,
    pub cvd_zscore:     f64,
    pub vector:         String,
    pub trace_id:       String,
    #[serde(default)] pub signal_source: String,
    #[serde(default)] pub trigger_type:  String,
    #[serde(default)] pub is_reentry:    bool,
}

// ── OrderIntent ──────────────────────────────────────────────────────────────
/// trade-manager → execution-gateway
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrderIntent {
    #[serde(default)] pub schema_version:   u16,
    pub strategy_id:      String,
    pub mode:             String,
    pub signal:           String,
    pub instrument_key:   String,
    pub trading_symbol:   String,
    pub exchange:         String,
    pub transaction_type: String,
    pub quantity:         i64,
    pub price_hint:       f64,
    pub sl_price:         f64,
    pub iv:               f64,
    pub iv_rank:          f64,
    pub delta:            f64,
    pub trace_id:         String,
    pub signal_ts:        f64,
    pub ts:               f64,
    // OCO bracket fields — only populated when signal == "PENDING_OCO"
    #[serde(default)] pub ce_instrument: String,
    #[serde(default)] pub ce_trigger:    f64,
    #[serde(default)] pub pe_instrument: String,
    #[serde(default)] pub pe_trigger:    f64,
}

// ── Fill ─────────────────────────────────────────────────────────────────────
/// execution-gateway → pnl-service
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Fill {
    #[serde(default)] pub schema_version:   u16,
    pub order_id:         String,
    pub strategy_id:      String,
    pub instrument_key:   String,
    pub trading_symbol:   String,
    pub fill_price:       f64,
    pub quantity:         i64,
    pub transaction_type: String,
    pub trace_id:         String,
    pub mode:             String,
    pub ts:               f64,
    pub sl_price:         f64,
    // t0→t4 latency chain in nanoseconds
    pub t0_tick_ns:       i64,
    pub t1_signal_ns:     i64,
    pub t2_gateway_ns:    i64,
    pub t3_broker_ack_ns: i64,
    pub t4_fill_ns:       i64,
}

// ── PositionEvent ─────────────────────────────────────────────────────────────
/// Event-sourced position log. Position state is always derived from replaying these.
/// pnl-service → position.events
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PositionEvent {
    #[serde(default)] pub schema_version: u16,
    pub event_type:     String,
    pub strategy_id:    String,
    pub symbol:         String,
    pub side:           String,
    pub quantity:       i64,
    pub avg_price:      f64,
    pub realized_pnl:   f64,
    pub open_qty:       i64,
    pub trace_id:       String,
    pub ts:             f64,
}

// ── EmergencyEvent ───────────────────────────────────────────────────────────
/// emergency-service → system.emergency
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EmergencyEvent {
    #[serde(default)] pub schema_version: u16,
    pub level:          u8,
    pub name:           String,
    pub source:         String,
    pub reason:         String,
    pub ts:             f64,
}

// ── Replay-only types (kept for replay-engine compatibility) ─────────────────

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct OptionSurface {
    pub spot: Option<f64>,
    pub ce:   Option<OptionLeg>,
    pub pe:   Option<OptionLeg>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct OptionLeg {
    pub instrument_key: Option<String>,
    pub trading_symbol: Option<String>,
    pub ltp:            Option<f64>,
    pub bid:            Option<f64>,
    pub ask:            Option<f64>,
    pub iv:             Option<f64>,
    pub iv_rank:        Option<f64>,
    pub delta:          Option<f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RiskDecision {
    #[serde(default)] pub schema_version: u16,
    pub line:           usize,
    pub kind:           String,
    pub strategy_id:    String,
    pub signal:         String,
    pub reason:         String,
    pub trace_id:       String,
    pub ts:             f64,
    pub context:        Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BarObserved {
    #[serde(default)] pub schema_version: u16,
    pub line:           usize,
    pub kind:           String,
    pub reason:         String,
    pub symbol:         String,
    pub trace_id:       String,
    pub ts:             f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(untagged)]
pub enum ReplayDecision {
    Risk(RiskDecision),
    Bar(BarObserved),
}

// ── Topic constants ───────────────────────────────────────────────────────────
/// Single source of truth for all Kafka topic names.
pub mod topics {
    pub const TICKS_UPSTOX_INDEX:   &str = "market.ticks.upstox.index";
    pub const TICKS_UPSTOX_FUTURES: &str = "market.ticks.upstox.futures";
    pub const TICKS_UPSTOX_OPTIONS: &str = "market.ticks.upstox.options";
    pub const TICKS_FLATTRADE:      &str = "market.ticks.flattrade";
    pub const DATA_QUALITY:         &str = "market.data_quality";
    pub const BARS:                 &str = "market.bars";
    /// ATM CE/PE 50-tick option bars from options-intelligence.
    /// Carries bar_retail_delta + bar_whale_delta for URS computation.
    pub const BARS_OPTIONS:         &str = "market.bars.options";
    /// Single canonical signals topic. SIM vs LIVE is metadata on the payload,
    /// not a separate topic — see project_v2_services.md (one sole truth).
    pub const SIGNALS_LIVE:         &str = "signals.live";
    pub const EXECUTIONS:           &str = "executions";
    pub const FILLS:                &str = "fills";
    pub const POSITION_EVENTS:      &str = "position.events";
    pub const SYSTEM_EMERGENCY:     &str = "system.emergency";
    pub const STRATEGY_EVENTS:      &str = "strategy.events";
}

// ── Version guard ─────────────────────────────────────────────────────────────
pub fn check_version(received: u16) -> Result<(), String> {
    if received > SCHEMA_VERSION {
        Err(format!(
            "schema_version mismatch: received={received} compiled={SCHEMA_VERSION} — upgrade this service"
        ))
    } else {
        Ok(())
    }
}
