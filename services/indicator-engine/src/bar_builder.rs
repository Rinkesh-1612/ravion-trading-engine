/// 50-tick bar builder for a single instrument.
/// Exact port of Python bar_builder.py — same dedup + monotonic timestamp logic.
use crate::bar::Bar;

const TICKS_PER_BAR: usize = 50;

struct TickEntry {
    ltp:       f64,
    trade_vol: f64,
    delta:     f64,
}

pub struct BarBuilder {
    ticks_per_bar: usize,
    buf:           Vec<TickEntry>,
    last_bar_ts:   f64,
}

impl BarBuilder {
    pub fn new() -> Self {
        Self {
            ticks_per_bar: TICKS_PER_BAR,
            buf:           Vec::with_capacity(TICKS_PER_BAR),
            last_bar_ts:   0.0,
        }
    }

    /// Feed one tick. `trade_vol` is the incremental (volume-diff) trade volume
    /// already computed by SymbolState; `delta` is its signed classification.
    /// Returns a partial Bar (OHLCV only, no indicators yet) when the bar closes.
    ///
    /// V1 PARITY (upstox_cvd_calculator._process_tick:517-521): quote-only ticks
    /// — those with no cumulative-volume increase (`trade_vol <= 0`) — `return None`
    /// and are NOT counted toward the 50-tick bar. Only real trades advance it.
    /// This is the exact bar stream BOTH z_matrix and AMS consume in V1
    /// (upstox_cvd_indicators: z_matrix_base.py:722, adaptive_mass_sniper_base.py:713).
    /// Counting every tick instead filled bars with quotes (only ~27% of future
    /// ticks are real trades), so each bar held ~⅓ the trading of a V1 bar and the
    /// z-score ran on a different timescale than the validated V1 system.
    pub fn update(
        &mut self,
        ltp: f64,
        trade_vol: f64,
        delta: f64,
        timestamp: f64,
    ) -> Option<Bar> {
        if trade_vol <= 0.0 {
            return None;
        }
        self.buf.push(TickEntry { ltp, trade_vol, delta });

        if self.buf.len() >= self.ticks_per_bar {
            Some(self.emit(timestamp))
        } else {
            None
        }
    }

    fn emit(&mut self, timestamp: f64) -> Bar {
        let open  = self.buf[0].ltp;
        let close = self.buf.last().unwrap().ltp;
        let high  = self.buf.iter().map(|t| t.ltp).fold(f64::NEG_INFINITY, f64::max);
        let low   = self.buf.iter().map(|t| t.ltp).fold(f64::INFINITY, f64::min);
        let vol   = self.buf.iter().map(|t| t.trade_vol).sum::<f64>();
        let delta = self.buf.iter().map(|t| t.delta).sum::<f64>();
        let count = self.buf.len() as u32;

        // monotonic 1-second dedup
        let mut ts = timestamp.floor();
        if ts <= self.last_bar_ts { ts = self.last_bar_ts + 1.0; }
        self.last_bar_ts = ts;

        self.buf.clear();

        // return partial bar — indicators filled in by SymbolState
        Bar {
            trace_id:   String::new(),
            symbol:     String::new(),
            timestamp:  ts,
            open, high, low, close,
            volume:     vol,
            net_delta:  delta,
            tick_count: count,
            trend_angle:        0.0,
            vector:             "GREY".into(),
            cvd_rolling:        0.0,
            cvd_momentum:       0.0,
            cvd_momentum_color: "GREY".into(),
            cvd_zscore:         0.0,
            lookback_target:    0.0,
            whale_ratio:        1.0,
            structure_high:     0.0,
            structure_low:      0.0,
            atr:                0.0,
            zscore_warmed:      false,
            wpr:                0.0,
            whale_net_delta:    0.0,
            bar_whale_vol:      0.0,
            bar_retail_vol:     0.0,
            bar_retail_delta:   0.0,
            bar_rhs:            0.0,
            rhs_score:          0.0,
            net_z:              0.0,
            avg_rhs:            0.0,
            whale_bias:         0,
            whale_conviction:   0.0,
            dg_inception_ts:    0.0,
            dg_inception_dir:   String::new(),
            dg_p_anchor:        0.0,
            dg_trapped_mass:    0.0,
            ats_live:           0.0,
            ats_baseline:       0.0,
            whale_net_delta_window: 0.0,
            cvd_cumulative:     0.0,
            cvd_open:           0.0,
            cvd_high:           0.0,
            cvd_low:            0.0,
            cvd_close:          0.0,
            cvd_mid_band:       0.0,
            cvd_upper_band:     0.0,
            cvd_lower_band:     0.0,
            cvd_zscore_signal:  String::new(),
            // URS / ATM delta — filled by main.rs after option bars arrive
            atm_call_retail_delta: 0.0,
            atm_call_whale_delta:  0.0,
            atm_put_retail_delta:  0.0,
            atm_put_whale_delta:   0.0,
            urs_score:             0.0,
            urs_signal:            "NEUTRAL".to_string(),
            bar_3_high:            0.0,
            bar_3_low:             0.0,
            ad_z:                  0.0,
        }
    }
}
