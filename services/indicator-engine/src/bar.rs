/// Completed 50-tick bar + all indicators.
/// Published to market.bars and written to ClickHouse bars table.
use serde::{Deserialize, Serialize};

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct Bar {
    // identity
    pub trace_id:   String,
    pub symbol:     String,
    pub timestamp:  f64,    // unix epoch seconds

    // OHLCV
    pub open:       f64,
    pub high:       f64,
    pub low:        f64,
    pub close:      f64,
    pub volume:     f64,
    pub net_delta:  f64,    // buy_vol - sell_vol
    pub tick_count: u32,

    // indicators (computed by indicator pipeline)
    pub trend_angle:        f64,
    pub vector:             String,  // "GREEN" | "RED" | "GREY"
    pub cvd_rolling:        f64,
    pub cvd_momentum:       f64,
    pub cvd_momentum_color: String,
    pub cvd_zscore:         f64,
    pub lookback_target:    f64,
    pub whale_ratio:        f64,
    pub structure_high:     f64,
    pub structure_low:      f64,
    pub atr:                f64,   // ATR-14
    pub zscore_warmed:      bool,  // true once 20+ bars seen for reliable z-score

    // whale / retail metrics (per bar)
    pub wpr:                f64,   // whale participation rate 0–100%
    pub whale_net_delta:    f64,   // signed institutional net delta
    pub bar_whale_vol:      f64,   // institutional volume (direction-agnostic)
    pub bar_retail_vol:     f64,   // retail volume (direction-agnostic)
    pub bar_retail_delta:   f64,   // signed retail net delta

    // price efficiency
    pub bar_rhs:            f64,   // (high-low)/volume × 10000
    pub rhs_score:          f64,   // bar_rhs / SMA20(bar_rhs)

    // FIFO Z=20 window metrics
    pub net_z:              f64,   // net signed Z accumulated until gross |Z|=20
    pub avg_rhs:            f64,   // mean bar_rhs in same FIFO window

    // whale bias (CLV classifier)
    pub whale_bias:         i8,    // +1 whale buy / -1 whale sell / 0 neutral
    pub whale_conviction:   f64,   // 0.0 – 1.0

    // dual-gate
    pub dg_inception_ts:    f64,
    pub dg_inception_dir:   String,
    pub dg_p_anchor:        f64,
    pub dg_trapped_mass:    f64,

    // average trade size — separated for the frontend ATS panel
    pub ats_live:           f64,
    pub ats_baseline:       f64,

    // whale_net_delta summed across the 20-gross-Z FIFO window (V1 parity)
    pub whale_net_delta_window: f64,

    // V1 upstox_cvd_indicators parity — session-scoped cumulative CVD OHLC + bands
    pub cvd_cumulative:  f64,   // session running sum of net_delta (resets at 09:15 IST)
    pub cvd_open:        f64,   // cvd_cumulative before this bar
    pub cvd_high:        f64,   // max(cvd_open, cvd_close)
    pub cvd_low:         f64,   // min(cvd_open, cvd_close)
    pub cvd_close:       f64,   // cvd_open + net_delta
    pub cvd_mid_band:    f64,   // cvd_open + mean(bar_deltas, 60-bar window)
    pub cvd_upper_band:  f64,   // cvd_mid_band + 2.5 × std_dev
    pub cvd_lower_band:  f64,   // cvd_mid_band − 2.5 × std_dev
    pub cvd_zscore_signal: String, // NOISE | NORMAL | EXTREME_BUY | EXTREME_SELL

    // ── ATM Delta Dashboard + Unified Retail Stress (URS) ────────────────────
    // See ravion_events::Bar for full sign-convention documentation.
    pub atm_call_retail_delta: f64,
    pub atm_call_whale_delta:  f64,
    pub atm_put_retail_delta:  f64,
    pub atm_put_whale_delta:   f64,
    pub urs_score:             f64,
    pub urs_signal:            String,  // NEUTRAL | CALL_ENTRY | PUT_ENTRY

    // Rolling 3-bar high/low for NIFTY future breakout trigger.
    pub bar_3_high: f64,
    pub bar_3_low:  f64,
    pub ad_z:       f64,
}
