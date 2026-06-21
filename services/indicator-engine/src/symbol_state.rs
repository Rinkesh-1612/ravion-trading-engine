/// Per-symbol state — owns all indicators, wires them together.
/// Exact port of Python symbol_state.py.
use crate::bar::Bar;
use crate::bar_builder::BarBuilder;
use crate::classifier::TradeClassifier;
use crate::indicators::{AdZScore, Atr, Ats, BarRhs, CvdMomentum, CvdZScore, DualGateState, NetZWindow, RollingSum, SmartLookback, TradeSide, TrendAngle, WhaleBias, WhaleBarAccumulator};
use crate::price_sieve::{PriceSieve, SieveForces};
use tracing::warn;

pub struct SymbolState {
    pub symbol:   String,
    classifier:   TradeClassifier,
    bar_builder:  BarBuilder,
    // V1 parity — track cumulative volume per-symbol so we can compute
    // trade_volume = cum_volume - prev_cum_volume on every tick and skip
    // quote-only updates from the whale/CVD path.
    prev_cum_volume: f64,
    // tick-level
    rolling_cvd:  RollingSum,
    ats:          Ats,
    whale_acc:    WhaleBarAccumulator,   // per-bar whale/retail volume split
    // bar-level
    atr:          Atr,
    trend_angle:  TrendAngle,
    smart_lb:     SmartLookback,
    cvd_momentum: CvdMomentum,
    cvd_zscore:   CvdZScore,
    bar_rhs:      BarRhs,               // price efficiency per bar + rhs_score
    net_z_win:    NetZWindow,           // FIFO Z=20 window → net_z + avg_rhs
    whale_bias:   WhaleBias,            // CLV high-volume bar classifier
    dual_gate:    DualGateState,
    // vector + structure
    vector:       &'static str,
    cur_vec_high: f64,
    cur_vec_low:  f64,
    pub structure_high: f64,
    pub structure_low:  f64,
    prev_vector:  &'static str,
    // session-scoped cumulative CVD (resets at 09:15 IST each day)
    session_cvd:  f64,
    // Rolling 3-bar high/low — breakout trigger for URS signals.
    // Stores the last 3 completed bar highs / lows (oldest first).
    bar_high_3:   std::collections::VecDeque<f64>,
    bar_low_3:    std::collections::VecDeque<f64>,
    // Sovereign Core price-bin sieve — NIFTY future only (the S/R engine targets
    // the index future). last_sieve_forces caches the latest bar-close result.
    sieve:             Option<PriceSieve>,
    last_sieve_forces: SieveForces,
    ad_z:              AdZScore,
}

impl SymbolState {
    pub fn new(symbol: String) -> Self {
        let has_sieve = symbol.contains("NIFTY") && symbol.contains("FUT");
        Self {
            symbol,
            classifier:   TradeClassifier::new(),
            bar_builder:  BarBuilder::new(),
            prev_cum_volume: 0.0,
            rolling_cvd:  RollingSum::new(100),
            ats:          Ats::new(3.0, 900.0),
            whale_acc:    WhaleBarAccumulator::new(),
            atr:          Atr::new(14),
            bar_rhs:      BarRhs::new(),
            net_z_win:    NetZWindow::new(),
            whale_bias:   WhaleBias::new(),
            dual_gate:    DualGateState::new(),
            // V1 EXACT: upstox_cvd_calculator uses EMA period 13 for NIFTY future
            // and stock futures (see upstox_cvd_calculator.py:260).
            trend_angle:  TrendAngle::new(13, 3),
            smart_lb:     SmartLookback::new(),
            cvd_momentum: CvdMomentum::new(3),
            cvd_zscore:   CvdZScore::new(),
            vector:       "GREY",
            cur_vec_high: 0.0,
            cur_vec_low:  f64::INFINITY,
            structure_high: 0.0,
            structure_low:  0.0,
            prev_vector:  "NONE",
            session_cvd:  0.0,
            bar_high_3:   std::collections::VecDeque::with_capacity(3),
            bar_low_3:    std::collections::VecDeque::with_capacity(3),
            sieve: if has_sieve { Some(PriceSieve::new()) } else { None },
            last_sieve_forces: SieveForces::default(),
            ad_z: AdZScore::new(),
        }
    }

    /// Process one raw tick. Returns completed bar when bar closes.
    ///
    /// V1 PARITY (upstox_cvd_calculator._process_tick):
    ///   1. ltp > 0 gate
    ///   2. trade_volume = cum_volume - prev_cum_volume — if ≤ 0, quote-only
    ///      update: skip whale/CVD accumulation entirely.
    ///   3. Classify trade direction (ask/bid priority, then tick-rule).
    ///   4. Aggregate whale/retail using V1 split (whale=ltq, retail=trade_vol).
    pub fn on_tick(
        &mut self,
        ltp: f64,
        cum_volume: f64,
        bid1: f64,
        ask1: f64,
        ltq: f64,
        timestamp: f64,
        trace_id: String,
    ) -> Option<Bar> {
        if ltp <= 0.0 { return None; }

        // V1: trade_volume from cumulative-volume delta. Quote-only ticks
        // (no volume change) are reported but never contribute to whale/CVD.
        let trade_vol = if cum_volume <= 0.0 {
            0.0
        } else if self.prev_cum_volume <= 0.0 {
            // First tick — seed prev_cum_volume, skip this tick for CVD/whale.
            self.prev_cum_volume = cum_volume;
            0.0
        } else if cum_volume > self.prev_cum_volume {
            let tv = cum_volume - self.prev_cum_volume;
            // Gap guard: only skip truly phantom reconnect ticks.
            // V1 (upstox_cvd_calculator.py:517) has NO upper bound — it processes
            // all positive deltas. Upstox v3 batches many trades between WebSocket
            // messages so a single update can carry 100k-400k+ cumulative delta
            // (confirmed in production data: 414k at close, 169k at open).
            // The old 50k threshold wrongly blocked ALL these legitimate batch ticks,
            // causing V2 retail_vol to be ~3x lower than V1 for high-volume bars.
            // 3M threshold catches genuine phantom resets (observed 2.26M at 09:28)
            // while allowing real large-batch trade ticks up to market close volume.
            if tv > 3_000_000.0 {
                warn!("{}: phantom tick (vol jump {:.0}), resetting cursor",
                      self.symbol, tv);
                self.prev_cum_volume = cum_volume;
                return None;
            }
            self.prev_cum_volume = cum_volume;
            tv
        } else if cum_volume < self.prev_cum_volume * 0.5 {
            // Cumulative volume dropped >50% — new session or gateway reconnect.
            // Reset cursor so subsequent ticks compute delta correctly.
            self.prev_cum_volume = cum_volume;
            self.session_cvd = 0.0;  // also reset session CVD accumulator
            0.0
        } else {
            0.0   // quote-only update
        };

        // V1 trade classification (classifier uses ask/bid priority + tick rule).
        // Pass trade_vol so buy_vol/sell_vol come out sized correctly.
        let (buy_vol, sell_vol) = self.classifier.classify(ltp, trade_vol, bid1, ask1);
        let delta = buy_vol - sell_vol;

        // ATS uses ltq (each tick is one "trade" of size ltq for ATS purposes).
        // This is V2-only — V1's option calc doesn't compute ATS for the future.
        self.ats.update(ltq, timestamp);

        // Whale/CVD/rolling-cvd: only accumulate on real trade ticks.
        if trade_vol > 0.0 {
            self.rolling_cvd.update(delta);
            let side = if delta > 0.0 { TradeSide::Buy }
                       else if delta < 0.0 { TradeSide::Sell }
                       else { TradeSide::None };
            self.whale_acc.on_tick(ltq, trade_vol, side);
            // Sieve on-cross release: track price moving between 10pt bins.
            if let Some(s) = self.sieve.as_mut() { s.on_tick(ltp); }
        }

        // track current vector price extremes for structure
        if ltp > self.cur_vec_high { self.cur_vec_high = ltp; }
        if ltp < self.cur_vec_low  { self.cur_vec_low  = ltp; }

        // V1 upstox_cvd_calculator counts only real trades toward the bar; pass the
        // incremental trade_vol so the builder skips quote-only ticks (trade_vol<=0).
        let mut bar = self.bar_builder.update(ltp, trade_vol, delta, timestamp)?;

        // bar-level indicators
        let atr      = self.atr.update(bar.high, bar.low, bar.close);
        let angle    = self.trend_angle.update(bar.close, atr);
        let lookback = self.smart_lb.update(angle, bar.volume);
        let (momentum, m_color) = self.cvd_momentum.update(bar.volume, bar.net_delta, lookback);
        let zscore   = self.cvd_zscore.update(bar.net_delta);

        // vector direction
        let new_vector: &'static str = if angle > 0.0 { "GREEN" } else if angle < 0.0 { "RED" } else { "GREY" };

        if self.prev_vector != "NONE" && new_vector != self.vector {
            match self.vector {
                "GREEN" if self.cur_vec_high > 0.0 => self.structure_high = self.cur_vec_high,
                "RED"   if self.cur_vec_low < f64::INFINITY => self.structure_low = self.cur_vec_low,
                _ => {}
            }
            self.cur_vec_high = ltp;
            self.cur_vec_low  = ltp;
        }
        self.prev_vector = self.vector;
        self.vector = new_vector;

        // fill in the bar fields
        bar.trace_id            = trace_id;
        bar.symbol              = self.symbol.clone();
        bar.trend_angle         = angle;
        bar.vector              = self.vector.to_string();
        bar.cvd_rolling         = self.rolling_cvd.value();
        bar.cvd_momentum        = momentum;
        bar.cvd_momentum_color  = m_color.to_string();
        bar.cvd_zscore          = zscore;
        bar.lookback_target     = lookback;
        bar.whale_ratio         = self.ats.whale_ratio;
        bar.structure_high      = self.structure_high;
        bar.structure_low       = self.structure_low;
        bar.atr                 = atr;
        bar.zscore_warmed       = self.cvd_zscore.is_warmed_up();
        bar.ats_live            = self.ats.ats_live;
        bar.ats_baseline        = self.ats.ats_baseline;

        // ── Whale / retail split (resets accumulator) ──────────────────────────
        let wm = self.whale_acc.bar_close();
        bar.wpr              = wm.wpr;
        bar.whale_net_delta  = wm.whale_net_delta;
        bar.bar_whale_vol    = wm.whale_vol;
        bar.bar_retail_vol   = wm.retail_vol;
        bar.bar_retail_delta = wm.retail_delta;

        // ── Sovereign Core sieve: write AD to the close bin + decayed S/R forces ──
        if self.sieve.is_some() {
            let f = self.sieve.as_mut().unwrap().on_bar_close(
                wm.whale_net_delta, wm.retail_delta, bar.high, bar.low, bar.close, ltp);
            self.last_sieve_forces = f;
        }

        // ── bar_rhs + rhs_score ────────────────────────────────────────────────
        let (b_rhs, rhs_sc) = self.bar_rhs.update(bar.high, bar.low, bar.volume);
        bar.bar_rhs   = b_rhs;
        bar.rhs_score = rhs_sc;

        // ── net_z + avg_rhs + whale_net_delta_window (FIFO Z=20 window) ──────
        let snap = self.net_z_win.update(zscore, b_rhs, wm.whale_net_delta);
        bar.net_z                  = snap.net_z;
        bar.avg_rhs                = snap.avg_rhs;
        bar.whale_net_delta_window = snap.whale_net_delta_window;

        // ── whale_bias (CLV classifier) ────────────────────────────────────────
        let (wb, wc) = self.whale_bias.update(bar.open, bar.high, bar.low, bar.close, bar.volume);
        bar.whale_bias       = wb;
        bar.whale_conviction = wc;

        // ── Dual-gate ──────────────────────────────────────────────────────────
        let dg_whale_vol = wm.whale_vol;
        if let Some(dg) = self.dual_gate.update(angle, bar.close, bar.high, bar.low, dg_whale_vol, bar.timestamp) {
            bar.dg_inception_ts    = dg.inception_ts;
            bar.dg_inception_dir   = dg.inception_dir.to_string();
            bar.dg_p_anchor        = dg.p_anchor;
            bar.dg_trapped_mass    = dg.trapped_mass;
        }

        // ── Session CVD OHLC + Bollinger bands (V1 upstox_cvd_indicators parity) ──
        let cvd_open  = self.session_cvd;
        let cvd_close = self.session_cvd + bar.net_delta;
        self.session_cvd = cvd_close;
        bar.cvd_open       = cvd_open;
        bar.cvd_close      = cvd_close;
        bar.cvd_high       = cvd_open.max(cvd_close);
        bar.cvd_low        = cvd_open.min(cvd_close);
        bar.cvd_cumulative = cvd_close;
        // Bands: mid = cvd_open + mean(60-bar delta window), ±2.5σ
        bar.cvd_mid_band   = cvd_open + self.cvd_zscore.mean;
        bar.cvd_upper_band = bar.cvd_mid_band + 2.5 * self.cvd_zscore.std;
        bar.cvd_lower_band = bar.cvd_mid_band - 2.5 * self.cvd_zscore.std;
        bar.cvd_zscore_signal = self.cvd_zscore.signal().to_string();

        // ── Rolling 3-bar high/low (URS breakout trigger) ────────────────────
        // Snapshot BEFORE pushing the current bar so the 3-bar range
        // reflects the 3 bars PRECEDING this one (classic "3-bar range break").
        bar.bar_3_high = if self.bar_high_3.is_empty() { 0.0 }
                         else { self.bar_high_3.iter().cloned().fold(f64::NEG_INFINITY, f64::max) };
        bar.bar_3_low  = if self.bar_low_3.is_empty()  { 0.0 }
                         else { self.bar_low_3.iter().cloned().fold(f64::INFINITY, f64::min) };

        if self.bar_high_3.len() == 3 { self.bar_high_3.pop_front(); }
        if self.bar_low_3.len()  == 3 { self.bar_low_3.pop_front();  }
        self.bar_high_3.push_back(bar.high);
        self.bar_low_3.push_back(bar.low);

        // URS fields are zeroed here — main.rs fills them after option bars arrive.
        bar.atm_call_retail_delta = 0.0;
        bar.atm_call_whale_delta  = 0.0;
        bar.atm_put_retail_delta  = 0.0;
        bar.atm_put_whale_delta   = 0.0;
        bar.urs_score             = 0.0;
        bar.urs_signal            = "NEUTRAL".to_string();
        bar.ad_z                  = self.ad_z.update(bar.high, bar.low, bar.close, wm.whale_net_delta, wm.retail_delta);

        Some(bar)
    }

    // ── Warm-start helpers ────────────────────────────────────────────────────

    /// Warm-start for PRIOR-SESSION bars (yesterday).
    /// Updates only cross-session convergence indicators: EMA, ATR, trend_angle,
    /// smart_lookback, cvd_zscore baseline.
    /// rolling_cvd and cvd_momentum are NOT updated — they are session-scoped
    /// in V1 (reset at 09:15 IST each day). Feeding yesterday's data into them
    /// poisons the session-open values.
    pub fn force_bar_update(
        &mut self,
        high:   f64,
        low:    f64,
        close:  f64,
        volume: f64,
        delta:  f64,
        whale_net_delta: f64,
        bar_retail_delta: f64,
    ) {
        let atr   = self.atr.update(high, low, close);
        let angle = self.trend_angle.update(close, atr);
        self.smart_lb.update(angle, volume);
        // V1 parity: z-score IS calibrated cross-session via Redis persistence.
        // Using yesterday's bars here gives the same distribution baseline so
        // today's extreme open bars get properly flagged (z ≈ ±5-6), not squashed.
        self.cvd_zscore.update(delta);
        self.vector = if angle > 0.0 { "GREEN" } else if angle < 0.0 { "RED" } else { "GREY" };
        self.ad_z.update(high, low, close, whale_net_delta, bar_retail_delta);

        // Sieve is session-scoped: prior-session bars must NOT update it.
        // Feeding yesterday's whale flows inflates today's S/R force from bar 1,
        // making live values incomparable to fresh-session replay values.
        // force_session_bar (today's bars) and on_bar_close (live) update the sieve.
    }

    /// Warm-start for CURRENT-SESSION bars (today, 09:15 IST onwards).
    /// Updates ALL indicators including session-scoped rolling_cvd + cvd_momentum.
    /// Used for mid-session restarts so CVD state is correctly restored.
    pub fn force_session_bar(
        &mut self,
        high:   f64,
        low:    f64,
        close:  f64,
        volume: f64,
        delta:  f64,
        whale_net_delta: f64,
        bar_retail_delta: f64,
    ) {
        let atr   = self.atr.update(high, low, close);
        let angle = self.trend_angle.update(close, atr);
        let lb    = self.smart_lb.update(angle, volume);
        self.cvd_momentum.update(volume, delta, lb);
        self.cvd_zscore.update(delta);
        self.rolling_cvd.update(delta);
        self.session_cvd += delta;
        self.vector = if angle > 0.0 { "GREEN" } else if angle < 0.0 { "RED" } else { "GREY" };
        self.ad_z.update(high, low, close, whale_net_delta, bar_retail_delta);

        if let Some(s) = self.sieve.as_mut() {
            self.last_sieve_forces = s.on_bar_close(
                whale_net_delta,
                bar_retail_delta,
                high,
                low,
                close,
                close,
            );
        }
    }

    pub fn current_angle(&self) -> f64 { self.trend_angle.value }
    pub fn current_vector(&self) -> &str { self.vector }

    /// Sovereign Core: current decayed S/R force bin-map (NIFTY future only).
    /// Vec of (price_level, decayed_force); +ve = support, −ve = resistance.
    pub fn sieve_snapshot(&self) -> Option<Vec<(i64, f64)>> {
        self.sieve.as_ref().map(|s| s.snapshot())
    }
    pub fn sieve_forces(&self) -> SieveForces { self.last_sieve_forces }
    /// Live forces vs the CURRENT ltp (recomputes decay + breakeven-released bins) —
    /// for the intra-bar real-time overlay, not the cached bar-close value.
    pub fn sieve_forces_at(&self, ltp: f64) -> Option<SieveForces> {
        self.sieve.as_ref().map(|s| s.forces(ltp))
    }
    pub fn has_sieve(&self) -> bool { self.sieve.is_some() }
}
