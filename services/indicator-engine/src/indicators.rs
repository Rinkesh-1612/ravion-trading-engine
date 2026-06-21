/// Stateful incremental indicators — exact Rust port of Python indicators.py.
/// All O(1) per update, no heap allocations in the hot path.
use std::collections::VecDeque;

// ── EMA ──────────────────────────────────────────────────────────────────────

pub struct Ema {
    multiplier: f64,
    pub value:  Option<f64>,
}

impl Ema {
    pub fn new(period: usize) -> Self {
        Self { multiplier: 2.0 / (period as f64 + 1.0), value: None }
    }
    pub fn update(&mut self, v: f64) -> f64 {
        let val = match self.value {
            None    => v,
            Some(e) => e + self.multiplier * (v - e),
        };
        self.value = Some(val);
        val
    }
}

// ── ATR ───────────────────────────────────────────────────────────────────────

pub struct Atr {
    period:     usize,
    prev_close: Option<f64>,
    atr:        Option<f64>,
}

impl Atr {
    pub fn new(period: usize) -> Self {
        Self { period, prev_close: None, atr: None }
    }

    pub fn update(&mut self, high: f64, low: f64, close: f64) -> f64 {
        let prev = match self.prev_close {
            None => { self.prev_close = Some(close); return high - low; }
            Some(p) => p,
        };
        self.prev_close = Some(close);

        let tr = (high - low)
            .max((high - prev).abs())
            .max((low  - prev).abs());

        // V1 parity (IncrementalATR): seed with first TR, then Wilder's from bar 2.
        // NOT SMA-first — that gave wrong values for the first ~14 bars vs V1.
        match self.atr {
            None => { self.atr = Some(tr); tr }
            Some(prev_atr) => {
                let atr = (prev_atr * (self.period as f64 - 1.0) + tr) / self.period as f64;
                self.atr = Some(atr);
                atr
            }
        }
    }

    pub fn value(&self) -> f64 {
        self.atr.unwrap_or(0.0)
    }
}

// ── TrendAngle ───────────────────────────────────────────────────────────────

pub struct TrendAngle {
    ema:           Ema,
    ema_buf:       VecDeque<f64>,
    slope_lookback: usize,
    pub value:     f64,
}

impl TrendAngle {
    pub fn new(ema_period: usize, slope_lookback: usize) -> Self {
        Self {
            ema: Ema::new(ema_period),
            ema_buf: VecDeque::with_capacity(slope_lookback + 1),
            slope_lookback,
            value: 0.0,
        }
    }

    pub fn update(&mut self, price: f64, atr: f64) -> f64 {
        let ema_val = self.ema.update(price);
        if self.ema_buf.len() == self.slope_lookback + 1 { self.ema_buf.pop_front(); }
        self.ema_buf.push_back(ema_val);

        if self.ema_buf.len() <= self.slope_lookback { return 0.0; }

        let effective_atr = if atr > 0.0 { atr } else { 1.0 };
        let raw_slope = self.ema_buf.back().unwrap() - self.ema_buf.front().unwrap();
        self.value = (raw_slope / self.slope_lookback as f64) / effective_atr;
        self.value
    }
}

// ── RollingSum ────────────────────────────────────────────────────────────────

pub struct RollingSum {
    window: VecDeque<f64>,
    total:  f64,
    period: usize,
}

impl RollingSum {
    pub fn new(period: usize) -> Self {
        Self { window: VecDeque::with_capacity(period), total: 0.0, period }
    }
    pub fn update(&mut self, v: f64) -> f64 {
        if self.window.len() == self.period {
            self.total -= self.window.pop_front().unwrap();
        }
        self.window.push_back(v);
        self.total += v;
        self.total
    }
    pub fn value(&self) -> f64 { self.total }
}

// ── SmartLookback ─────────────────────────────────────────────────────────────

pub struct SmartLookback {
    vol_buf:  VecDeque<f64>,
    ema:      Ema,
    baseline: f64,
    ready:    bool,
    pub value: f64,
}

impl SmartLookback {
    const BASE_MULT:   f64 = 3.0;
    const SENSITIVITY: f64 = 20.0;
    const MIN_MULT:    f64 = 0.5;
    const WINDOW:      usize = 20;

    pub fn new() -> Self {
        Self {
            vol_buf:  VecDeque::with_capacity(120),
            ema:      Ema::new(5),
            baseline: 0.0,
            ready:    false,
            value:    0.0,
        }
    }

    pub fn update(&mut self, trend_angle: f64, bar_volume: f64) -> f64 {
        if bar_volume > 0.0 {
            if self.vol_buf.len() == 120 { self.vol_buf.pop_front(); }
            self.vol_buf.push_back(bar_volume);
            if !self.ready {
                self.baseline = bar_volume;
                self.ready = true;
            } else {
                let n = self.vol_buf.len().min(Self::WINDOW);
                let recent: f64 = self.vol_buf.iter().rev().take(n).sum();
                self.baseline = recent / n as f64;
            }
        }
        let vel = 1.0 + trend_angle.abs() * Self::SENSITIVITY;
        let dynamic = (self.baseline * Self::BASE_MULT) / vel;
        let raw = dynamic.max(self.baseline * Self::MIN_MULT);
        self.value = self.ema.update(raw);
        self.value
    }
}

// ── CVDMomentum ───────────────────────────────────────────────────────────────

pub struct CvdMomentum {
    ema:     Ema,
    history: VecDeque<(f64, f64)>,  // (delta, volume)
    prev:    Option<f64>,
    pub value: f64,
    pub color: &'static str,
}

impl CvdMomentum {
    pub fn new(ema_span: usize) -> Self {
        Self {
            ema:     Ema::new(ema_span),
            history: VecDeque::with_capacity(500),
            prev:    None,
            value:   0.0,
            color:   "GREY",
        }
    }

    pub fn update(&mut self, bar_volume: f64, bar_delta: f64, lookback_target: f64) -> (f64, &'static str) {
        if bar_volume == 0.0 { return (self.value, self.color); }

        if self.history.len() == 500 { self.history.pop_front(); }
        self.history.push_back((bar_delta, bar_volume));

        let window: Vec<(f64,f64)> = if lookback_target <= 0.0 {
            self.history.iter().rev().take(10).cloned().collect()
        } else {
            let mut w = Vec::new();
            let mut cum = 0.0;
            for &(d, v) in self.history.iter().rev() {
                w.push((d, v));
                cum += v;
                if cum >= lookback_target { break; }
            }
            w
        };

        let sum_d: f64 = window.iter().map(|(d,_)| d).sum();
        let sum_v: f64 = window.iter().map(|(_,v)| v).sum();
        if sum_v == 0.0 { return (self.value, self.color); }

        let smoothed = self.ema.update((sum_d / sum_v) * 100.0);

        self.color = match self.prev {
            None => "GREY",
            Some(p) => {
                if smoothed > 0.0 {
                    if smoothed > p { "BRIGHT_GREEN" } else { "DARK_GREEN" }
                } else {
                    if smoothed < p { "BRIGHT_RED" } else { "DARK_RED" }
                }
            }
        };
        self.prev  = Some(smoothed);
        self.value = smoothed;
        (smoothed, self.color)
    }
}

// ── ATS (average trade size) ──────────────────────────────────────────────────

pub struct Ats {
    live_secs:      f64,
    baseline_secs:  f64,
    live_ticks:     VecDeque<(f64, f64)>,   // (ts, qty)
    baseline_samples: VecDeque<(f64, f64)>, // (ts, ats_live)
    last_sample_ts: f64,
    pub ats_live:     f64,
    pub ats_baseline: f64,
    pub whale_ratio:  f64,
}

impl Ats {
    pub fn new(live_secs: f64, baseline_secs: f64) -> Self {
        Self {
            live_secs, baseline_secs,
            live_ticks:       VecDeque::new(),
            baseline_samples: VecDeque::new(),
            last_sample_ts:   0.0,
            ats_live: 0.0, ats_baseline: 0.0, whale_ratio: 1.0,
        }
    }

    pub fn update(&mut self, qty: f64, ts: f64) {
        self.live_ticks.push_back((ts, qty));
        while let Some(&(t, _)) = self.live_ticks.front() {
            if ts - t > self.live_secs { self.live_ticks.pop_front(); } else { break; }
        }
        if !self.live_ticks.is_empty() {
            let total: f64 = self.live_ticks.iter().map(|(_,q)| q).sum();
            self.ats_live = total / self.live_ticks.len() as f64;
        }

        if ts - self.last_sample_ts >= 1.0 {
            self.baseline_samples.push_back((ts, self.ats_live));
            self.last_sample_ts = ts;
            while let Some(&(t, _)) = self.baseline_samples.front() {
                if ts - t > self.baseline_secs { self.baseline_samples.pop_front(); } else { break; }
            }
            if !self.baseline_samples.is_empty() {
                let sum: f64 = self.baseline_samples.iter().map(|(_,a)| a).sum();
                self.ats_baseline = sum / self.baseline_samples.len() as f64;
            } else {
                self.ats_baseline = self.ats_live;
            }
        }

        self.whale_ratio = if self.ats_baseline > 0.0 { self.ats_live / self.ats_baseline } else { 1.0 };
    }
}

// ── CVDZScore ─────────────────────────────────────────────────────────────────
// V1-exact: 60-bar window, population variance (/ n not / n-1), warmed after 20 bars.

pub struct CvdZScore {
    history:       VecDeque<f64>,
    pub value:     f64,
    pub mean:      f64,
    pub std:       f64,
    pub bars_seen: usize,
}

impl CvdZScore {
    // V1 EXACT match (upstox_cvd_calculator.DeltaZScore):
    //   period = 60, warmup = 5 bars, POPULATION variance (/ n not / n-1).
    const WINDOW:    usize = 60;
    const WARMUP:    usize = 5;

    pub fn new() -> Self {
        Self { history: VecDeque::with_capacity(Self::WINDOW), value: 0.0, mean: 0.0, std: 0.0, bars_seen: 0 }
    }

    pub fn update(&mut self, delta: f64) -> f64 {
        if self.history.len() == Self::WINDOW { self.history.pop_front(); }
        self.history.push_back(delta);
        self.bars_seen += 1;
        let n = self.history.len();
        if n < Self::WARMUP { self.value = 0.0; self.mean = 0.0; self.std = 0.0; return 0.0; }

        let mean = self.history.iter().sum::<f64>() / n as f64;
        let var  = self.history.iter().map(|x| (x - mean).powi(2)).sum::<f64>() / n as f64;
        let std  = var.sqrt();
        self.mean  = mean;
        self.std   = std;
        self.value = if std > 0.0 { (delta - mean) / std } else { 0.0 };
        self.value
    }

    /// V1 signal classifier (upstox_cvd_calculator.py DeltaZScore.update)
    pub fn signal(&self) -> &'static str {
        let z = self.value;
        if z > 2.0        { "EXTREME_BUY"  }
        else if z < -2.0  { "EXTREME_SELL" }
        else if z > -0.7 && z < 0.7 { "NOISE" }
        else              { "NORMAL" }
    }

    pub fn is_warmed_up(&self) -> bool { self.bars_seen >= Self::WARMUP }
}

// ── WhaleBarAccumulator ───────────────────────────────────────────────────────
// Accumulates per-bar whale metrics (WPR and net whale delta).
// "Whale" = trade where qty >= ats_baseline × threshold (or minimum floor).
// Resets on each bar close via bar_close().

/// All per-bar whale / retail metrics — V1 EXACT model
/// (upstox_cvd_calculator.TickBar fields + _complete_bar):
///
///   whale classification:   `ltq >= 500` (fixed threshold)
///   whale_buy_vol  += ltq           (uses LAST TRADE QTY, not trade_volume)
///   whale_sell_vol += ltq           (same)
///   retail_buy_vol  += trade_volume (uses cum-volume delta)
///   retail_sell_vol += trade_volume (same)
///
/// The asymmetry is intentional in V1 — whale aggregates per-fill size,
/// retail aggregates per-tick volume flow. Different scales, different reads.
pub struct WhaleBarMetrics {
    pub wpr:             f64,   // whale_vol / (whale_vol + retail_vol) × 100
    pub whale_net_delta: f64,   // whale_buy_vol − whale_sell_vol (ltq-scaled)
    pub whale_vol:       f64,   // whale_buy_vol + whale_sell_vol
    pub retail_vol:      f64,   // retail_buy_vol + retail_sell_vol (trade_vol-scaled)
    pub retail_delta:    f64,   // retail_buy_vol − retail_sell_vol
}

/// V1 WHALE_THRESHOLD (upstox_cvd_calculator.py:97)
const WHALE_LTQ_THRESHOLD: f64 = 500.0;

pub struct WhaleBarAccumulator {
    whale_buy_vol:  f64,
    whale_sell_vol: f64,
    retail_buy_vol: f64,
    retail_sell_vol: f64,
}

#[derive(Copy, Clone, Eq, PartialEq)]
pub enum TradeSide { Buy, Sell, None }

impl WhaleBarAccumulator {
    pub fn new() -> Self {
        Self {
            whale_buy_vol:   0.0,
            whale_sell_vol:  0.0,
            retail_buy_vol:  0.0,
            retail_sell_vol: 0.0,
        }
    }

    /// V1 _process_tick whale logic (lines 569-580):
    ///   if delta > 0 (BUY)  → whale if ltq>=500: whale_buy_vol  += ltq
    ///                         else:               retail_buy_vol  += trade_volume
    ///   elif delta < 0 (SELL) → mirror
    ///   else: do nothing
    pub fn on_tick(&mut self, ltq: f64, trade_volume: f64, side: TradeSide) {
        match side {
            TradeSide::Buy => {
                if ltq >= WHALE_LTQ_THRESHOLD {
                    self.whale_buy_vol += ltq;
                } else {
                    self.retail_buy_vol += trade_volume;
                }
            }
            TradeSide::Sell => {
                if ltq >= WHALE_LTQ_THRESHOLD {
                    self.whale_sell_vol += ltq;
                } else {
                    self.retail_sell_vol += trade_volume;
                }
            }
            TradeSide::None => {}
        }
    }

    /// Drain bar metrics and reset accumulators.
    pub fn bar_close(&mut self) -> WhaleBarMetrics {
        let whale_vol  = self.whale_buy_vol  + self.whale_sell_vol;
        let retail_vol = self.retail_buy_vol + self.retail_sell_vol;
        let total      = whale_vol + retail_vol;
        let m = WhaleBarMetrics {
            wpr:             if total > 0.0 { (whale_vol / total) * 100.0 } else { 0.0 },
            whale_net_delta: self.whale_buy_vol  - self.whale_sell_vol,
            whale_vol,
            retail_vol,
            retail_delta:    self.retail_buy_vol - self.retail_sell_vol,
        };
        self.whale_buy_vol   = 0.0;
        self.whale_sell_vol  = 0.0;
        self.retail_buy_vol  = 0.0;
        self.retail_sell_vol = 0.0;
        m
    }
}

// ── DualGateState ─────────────────────────────────────────────────────────────
// Detects validated angle zero-crossings and accumulates "trapped mass".
//
// Logic (ported from V1 indicator_calculator_service):
//   1. When trend_angle changes sign (prev ≠ 0 → new sign), record a pending cross.
//   2. Cross becomes "validated" when |angle| subsequently reaches 0.12 (threshold).
//   3. p_anchor = NIFTY close at validation moment.
//   4. Trapped mass: for each subsequent bar where price stays "wrong side" of p_anchor
//      (BULLISH: bar_high < p_anchor; BEARISH: bar_low > p_anchor), add whale_vol.

pub struct DualGateState {
    prev_sign:       i8,    // -1 | 0 | 1
    // validated crossing state
    pub validated:   bool,
    pub inception_ts:     f64,
    pub inception_dir:    &'static str,  // "BULLISH" | "BEARISH"
    pub p_anchor:         f64,
    pub trapped_mass:     f64,
    // pending (not yet validated) crossing
    pending_ts:      f64,
    pending_dir:     &'static str,
    peak_angle_post: f64,   // max |angle| since pending cross
}

pub struct DualGateSnapshot {
    pub inception_ts:  f64,
    pub inception_dir: &'static str,
    pub p_anchor:      f64,
    pub trapped_mass:  f64,
}

impl DualGateState {
    pub fn new() -> Self {
        Self {
            prev_sign: 0,
            validated: false,
            inception_ts:  0.0,
            inception_dir: "",
            p_anchor:      0.0,
            trapped_mass:  0.0,
            pending_ts:    0.0,
            pending_dir:   "",
            peak_angle_post: 0.0,
        }
    }

    /// Update on each completed bar. Returns current snapshot if a validated cross exists.
    pub fn update(
        &mut self,
        angle:      f64,
        close:      f64,
        bar_high:   f64,
        bar_low:    f64,
        whale_vol:  f64,
        ts:         f64,
    ) -> Option<DualGateSnapshot> {
        let sign: i8 = if angle >  0.005 { 1 }
                       else if angle < -0.005 { -1 }
                       else { 0 };

        // Detect zero-crossing (sign flip, ignoring GREY)
        if self.prev_sign != 0 && sign != 0 && sign != self.prev_sign {
            self.pending_ts      = ts;
            self.pending_dir     = if sign > 0 { "BULLISH" } else { "BEARISH" };
            self.peak_angle_post = 0.0;
            // reset validated state for the new cross
            self.validated    = false;
            self.trapped_mass = 0.0;
        }

        if sign != 0 { self.prev_sign = sign; }

        // Try to validate pending cross
        if self.pending_ts > 0.0 && !self.validated {
            self.peak_angle_post = f64::max(self.peak_angle_post, angle.abs());
            if self.peak_angle_post >= 0.12 {
                self.validated        = true;
                self.inception_ts     = self.pending_ts;
                self.inception_dir    = self.pending_dir;
                self.p_anchor         = close;   // lock anchor at validation bar
                self.pending_ts       = 0.0;
            }
        }

        // Accumulate trapped mass for validated cross
        if self.validated {
            let is_trapped = if self.inception_dir == "BULLISH" {
                bar_high < self.p_anchor   // longs entered but price never broke above anchor
            } else {
                bar_low > self.p_anchor    // shorts entered but price never broke below anchor
            };
            if is_trapped {
                self.trapped_mass += whale_vol;
            }

            return Some(DualGateSnapshot {
                inception_ts:  self.inception_ts,
                inception_dir: self.inception_dir,
                p_anchor:      self.p_anchor,
                trapped_mass:  self.trapped_mass,
            });
        }

        None
    }
}

// ── BarRhs ────────────────────────────────────────────────────────────────────
// bar_rhs  = (high - low) / volume × 10_000  (price range per unit volume)
// rhs_score = current bar_rhs / SMA20(bar_rhs)  (relative efficiency vs rolling mean)
// High bar_rhs = market moving a lot per contract traded (thin, efficient)
// Low bar_rhs  = heavy volume absorbed without much price movement

pub struct BarRhs {
    history: VecDeque<f64>,  // rolling bar_rhs values (maxlen=20)
}

impl BarRhs {
    pub fn new() -> Self {
        Self { history: VecDeque::with_capacity(20) }
    }

    /// Returns (bar_rhs, rhs_score).
    pub fn update(&mut self, high: f64, low: f64, volume: f64) -> (f64, f64) {
        let bar_rhs = if volume > 0.0 { (high - low) / volume * 10_000.0 } else { 0.0 };
        if self.history.len() == 20 { self.history.pop_front(); }
        self.history.push_back(bar_rhs);
        let mean = self.history.iter().sum::<f64>() / self.history.len() as f64;
        let rhs_score = if mean > 0.0 { bar_rhs / mean } else { 0.0 };
        (bar_rhs, rhs_score)
    }

    pub fn last_rhs(&self) -> f64 {
        self.history.back().copied().unwrap_or(0.0)
    }
}

// ── NetZ / AvgRhs (FIFO Z=20 window) ─────────────────────────────────────────
// Walk Z-score history newest → oldest accumulating until gross |Z| = 20.0.
// net_z    = Σ signed Z in that window  (momentum persistence measure)
// avg_rhs  = mean bar_rhs in same window (order book density in the window)
// This exactly ports V1's _compute_z_force_window() from z_matrix_base.py.

pub struct NetZWindow {
    z_hist:    VecDeque<f64>,
    rhs_hist:  VecDeque<f64>,
    /// Per-bar whale_net_delta (from WhaleBarAccumulator), summed across the same
    /// gross-|Z|=20 FIFO window. V1 z_matrix_base._compute_z_force_window does exactly
    /// this and ships it as `whale.net_delta` to the frontend Whale Intent chart.
    whale_hist: VecDeque<f64>,
}

pub struct NetZSnapshot {
    pub net_z:                    f64,
    pub avg_rhs:                  f64,
    /// Σ(bar_whale_delta) across the 20-gross-Z FIFO window.
    pub whale_net_delta_window:   f64,
}

impl NetZWindow {
    const MAX: usize = 200;
    const TARGET_GROSS: f64 = 20.0;

    pub fn new() -> Self {
        Self {
            z_hist:     VecDeque::with_capacity(Self::MAX),
            rhs_hist:   VecDeque::with_capacity(Self::MAX),
            whale_hist: VecDeque::with_capacity(Self::MAX),
        }
    }

    /// Push new bar Z + bar_rhs + bar's whale_net_delta. Returns the window snapshot.
    pub fn update(&mut self, z: f64, bar_rhs: f64, bar_whale_delta: f64) -> NetZSnapshot {
        if self.z_hist.len() == Self::MAX {
            self.z_hist.pop_front();
            self.rhs_hist.pop_front();
            self.whale_hist.pop_front();
        }
        self.z_hist.push_back(z);
        self.rhs_hist.push_back(bar_rhs);
        self.whale_hist.push_back(bar_whale_delta);

        let mut gross     = 0.0f64;
        let mut net_z     = 0.0f64;
        let mut rhs_sum   = 0.0f64;
        let mut rhs_n     = 0usize;
        let mut whale_sum = 0.0f64;

        let zs = self.z_hist.iter().rev();
        let rs = self.rhs_hist.iter().rev();
        let ws = self.whale_hist.iter().rev();

        for ((zv, rv), wv) in zs.zip(rs).zip(ws) {
            let az = zv.abs();
            if gross > 0.0 && gross + az > Self::TARGET_GROSS { break; }
            gross     += az;
            net_z     += zv;
            rhs_sum   += rv;
            rhs_n     += 1;
            whale_sum += wv;
            if gross >= Self::TARGET_GROSS { break; }
        }

        let avg_rhs = if rhs_n > 0 { rhs_sum / rhs_n as f64 } else { 0.0 };
        NetZSnapshot {
            net_z,
            avg_rhs,
            whale_net_delta_window: whale_sum,
        }
    }
}

// ── WhaleBias ─────────────────────────────────────────────────────────────────
// CLV (Close Location Value) classifier for unusually high-volume bars.
// If a bar's volume > 2.5× baseline AND close is near high  → +1 (whale buy)
// If a bar's volume > 2.5× baseline AND close is near low   → -1 (whale sell)
// Ports V1's WhaleBiasDetector from cvd_v5_calculator.py.

pub struct WhaleBias {
    vol_hist: VecDeque<f64>,
    pub bias:        i8,
    pub conviction:  f64,
}

impl WhaleBias {
    const WINDOW:      usize = 100;
    const WHALE_MULT:  f64   = 2.5;
    const CLV_HIGH:    f64   = 0.65;
    const CLV_LOW:     f64   = 0.35;

    pub fn new() -> Self {
        Self { vol_hist: VecDeque::with_capacity(Self::WINDOW), bias: 0, conviction: 0.0 }
    }

    pub fn update(&mut self, open: f64, high: f64, low: f64, close: f64, volume: f64) -> (i8, f64) {
        if self.vol_hist.len() == Self::WINDOW { self.vol_hist.pop_front(); }
        self.vol_hist.push_back(volume);
        let baseline = self.vol_hist.iter().sum::<f64>() / self.vol_hist.len() as f64;

        if volume < baseline * Self::WHALE_MULT {
            self.bias = 0; self.conviction = 0.0;
            return (0, 0.0);
        }

        let range = high - low;
        if range <= 0.0 { return (0, 0.0); }
        let clv = (close - low) / range;

        let (b, c) = if clv >= Self::CLV_HIGH {
            (1i8, clv)
        } else if clv <= Self::CLV_LOW {
            (-1i8, 1.0 - clv)
        } else {
            (0i8, 0.0)
        };

        self.bias       = b;
        self.conviction = c;
        (b, c)
    }
}

// ── AdZScore ─────────────────────────────────────────────────────────────────
// Rolling Adjusted Delta Z-Score (max 20 bars).
// Ported from Python z_matrix.py.
pub struct AdZScore {
    history: std::collections::VecDeque<f64>,
}

impl AdZScore {
    pub fn new() -> Self {
        Self { history: std::collections::VecDeque::with_capacity(20) }
    }

    pub fn update(&mut self, high: f64, low: f64, close: f64, whale_net_delta: f64, bar_retail_delta: f64) -> f64 {
        let rng = high - low;
        let absorption = if rng > 1e-9 { (high - close) / rng } else { 0.0 };
        let pwd = -bar_retail_delta * absorption;
        let ad = 1.5 * whale_net_delta + 1.2 * pwd + 0.5 * bar_retail_delta;

        if self.history.len() == 20 {
            self.history.pop_front();
        }
        self.history.push_back(ad);

        let n = self.history.len();
        if n < 5 {
            return 0.0;
        }

        let mu = self.history.iter().sum::<f64>() / n as f64;
        let var = self.history.iter().map(|&x| (x - mu).powi(2)).sum::<f64>() / n as f64;
        let sd = var.sqrt();

        if sd > 1e-9 {
            (ad - mu) / sd
        } else {
            0.0
        }
    }
}

