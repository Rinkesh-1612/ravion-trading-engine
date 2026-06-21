/// Raw tick from Redpanda market.ticks.upstox.* topics.
/// Deserialised from JSON published by upstox-gateway.
use serde::Deserialize;

#[derive(Debug, Deserialize, Clone)]
pub struct Tick {
    pub trace_id:        String,
    pub ts:              String,   // ISO-8601
    pub ts_ns:           i64,
    pub instrument_key:  String,
    pub symbol:          String,
    pub instrument_type: String,
    pub ltp:             f64,
    pub ltq:             f64,
    pub volume:          f64,      // cumulative volume (resets daily)
    pub bid1_price:      f64,
    pub ask1_price:      f64,
    // L2-L5 not needed for indicator compute
}
