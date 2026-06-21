/// Hybrid L2 + tick-rule trade direction classifier.
/// Identical logic to Python classifiers.py — ported to Rust.
pub struct TradeClassifier {
    prev_price: Option<f64>,
}

impl TradeClassifier {
    pub fn new() -> Self {
        Self { prev_price: None }
    }

    /// Returns (buy_volume, sell_volume) for this tick.
    ///
    /// V1 EXACT (upstox_cvd_calculator._process_tick:525-540):
    ///   1. If ask>0 AND ltp>=ask  → BUY
    ///   2. elif bid>0 AND ltp<=bid → SELL
    ///   3. elif prev_ltp set → tick rule (up=BUY, down=SELL, flat=0)
    ///   4. else 0
    ///
    /// Note step 3 returns (0,0) on FLAT in V1 (delta=0). V2 previously fell
    /// back to `self.direction` (the last non-flat direction) — that biases
    /// classification when bid/ask are absent. Matching V1 means flat = 0.
    pub fn classify(&mut self, ltp: f64, qty: f64, bid1: f64, ask1: f64) -> (f64, f64) {
        if qty <= 0.0 || ltp <= 0.0 {
            return (0.0, 0.0);
        }

        // L1 priority — guarded with > 0 like V1
        if ask1 > 0.0 && ltp >= ask1 {
            self.prev_price = Some(ltp);
            return (qty, 0.0);
        }
        if bid1 > 0.0 && ltp <= bid1 {
            self.prev_price = Some(ltp);
            return (0.0, qty);
        }

        // Tick rule fallback — only fires when we have a prior tick to compare against
        let result = match self.prev_price {
            Some(prev) if ltp > prev => (qty, 0.0),
            Some(prev) if ltp < prev => (0.0, qty),
            _                        => (0.0, 0.0),   // first tick or flat ⇒ no signal
        };
        self.prev_price = Some(ltp);
        result
    }
}
