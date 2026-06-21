//! Sovereign Core v5.3 — Price-Bin Sieve (Decayed Volume Profile Mode).
//!
//! Per-10-point-step order-flow Support / Resistance force with exponential time
//! decay. Bins are never reset on price crossing, preserving historical S/R zones.
//!
//! Weights (spec §3): AD = 1.5·WD + 0.5·RD + 1.2·PWD
//! Decay (spec §4):   decayed = AD · 0.97^(current_bar − last_bar)

use std::collections::BTreeMap;

const STEP:  f64 = 10.0;   // 10-point price bins
const DECAY: f64 = 0.97;   // ~20-bar half-life

#[derive(Clone, Copy)]
struct Bin {
    ad:             f64,   // accumulated weighted Adjusted Sieve Delta
    last_bar:       u64,   // bar index this level last transacted / reset
    has_moved_away: bool,
    has_returned:   bool,
}

/// Decayed forces vs the current LTP at a bar close.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct SieveForces {
    pub support:    f64,   // F_below — decayed positive force below LTP (green)
    pub resistance: f64,   // F_above — decayed |negative| force above LTP (red)
}

pub struct PriceSieve {
    bins:      BTreeMap<i64, Bin>,
    bar_index: u64,
}

impl PriceSieve {
    pub fn new() -> Self {
        Self { bins: BTreeMap::new(), bar_index: 0 }
    }

    #[inline]
    fn step_of(price: f64) -> i64 { ((price / STEP).round() as i64) * (STEP as i64) }

    /// One transaction tick. Track price movement relative to bins.
    pub fn on_tick(&mut self, ltp: f64) {
        if ltp <= 0.0 { return; }
        let b = Self::step_of(ltp);
        for (&st, bin) in self.bins.iter_mut() {
            if bin.ad != 0.0 {
                if b == st {
                    if bin.has_moved_away {
                        bin.has_returned = true;
                    }
                } else {
                    bin.has_moved_away = true;
                }
            }
        }
    }

    /// 50-tick bar close. Compute PWD (passive whale absorption from where the
    /// close sat in the bar range), the weighted AD, add it to the close bin, then
    /// return decayed Support/Resistance vs `ltp`. Advances the bar index.
    ///   wd = aggressive whale net delta, rd = aggressive retail net delta.
    pub fn on_bar_close(
        &mut self, wd: f64, rd: f64, high: f64, low: f64, close: f64, ltp: f64,
    ) -> SieveForces {
        // Reset check for existing bins:
        // - Support (ad > 0.0) resets when price moves away, returns, and closes below (close < st).
        // - Resistance (ad < 0.0) resets when price moves away, returns, and closes above (close > st).
        for (&st, bin) in self.bins.iter_mut() {
            if bin.ad != 0.0 && bin.has_returned {
                let is_support = bin.ad > 0.0;
                let reset_condition = if is_support {
                    close < st as f64
                } else {
                    close > st as f64
                };
                if reset_condition {
                    bin.ad = 0.0;
                    bin.has_moved_away = false;
                    bin.has_returned = false;
                    bin.last_bar = self.bar_index;
                }
            }
        }

        let br = if high > low { high - low } else { 1.0 };
        let pwd = if rd < 0.0 {
            // retail panic → whales absorb buys; bounce off low
            rd.abs() * ((close - low) / br)
        } else if rd > 0.0 {
            // retail FOMO → whales distribute; fade off high
            -(rd * ((high - close) / br))
        } else {
            0.0
        };
        let ad = 1.5 * wd + 0.5 * rd + 1.2 * pwd;

        let cs = Self::step_of(close);
        let e = self.bins.entry(cs).or_insert(Bin {
            ad: 0.0,
            last_bar: self.bar_index,
            has_moved_away: false,
            has_returned: false,
        });
        e.ad += ad;
        e.last_bar = self.bar_index;
        e.has_moved_away = false;
        e.has_returned = false;

        self.bar_index += 1;
        self.forces(ltp)   // compute after increment so decay matches snapshot()
    }

    /// Decayed Support/Resistance vs `ltp` (does not advance the bar index).
    ///
    /// Classification is by POSITION only, not force sign:
    ///   below LTP → support  (direct longs defending + trapped shorts covering)
    ///   above LTP → resistance (direct shorts pressing + trapped longs selling at BE)
    pub fn forces(&self, ltp: f64) -> SieveForces {
        let mut f = SieveForces::default();
        for (&st, bin) in self.bins.iter() {
            let dd = bin.ad * DECAY.powi((self.bar_index - bin.last_bar) as i32);
            let abs = dd.abs();
            if abs < 0.001 { continue; }
            if (st as f64) < ltp {
                f.support += abs;
            } else if (st as f64) > ltp {
                f.resistance += abs;
            }
        }
        f
    }

    /// Current decayed bin map for the on-chart overlay: (price_level, decayed_force).
    /// Positive = support (green), negative = resistance (red). Skips trivial bins.
    pub fn snapshot(&self) -> Vec<(i64, f64)> {
        let cur = self.bar_index;
        self.bins.iter().filter_map(|(&st, bin)| {
            let dd = bin.ad * DECAY.powi(cur.saturating_sub(bin.last_bar) as i32);
            if dd.abs() > 1.0 { Some((st, dd)) } else { None }
        }).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bin_rounding() {
        assert_eq!(PriceSieve::step_of(23456.0), 23460);
        assert_eq!(PriceSieve::step_of(23454.0), 23450);
    }

    #[test]
    fn ad_and_forces_with_move_return_close_below_reset() {
        let mut s = PriceSieve::new();
        s.on_tick(23500.0);
        // Bar closes at 23500 with whale buying + retail panic-sell absorbed at the
        // low → positive AD parked at the 23500 bin.
        let f = s.on_bar_close(/*wd*/ 4000.0, /*rd*/ -1000.0,
                               /*high*/ 23505.0, /*low*/ 23495.0, /*close*/ 23500.0,
                               /*ltp*/ 23520.0);
        // 23500 sits below ltp 23520 with positive force → support.
        assert!(f.support > 0.0, "expected support, got {f:?}");
        assert_eq!(f.resistance, 0.0);

        // Price moves AWAY to 23520 — the 23500 force stays trapped (not wiped).
        s.on_tick(23520.0);
        assert!(s.forces(23520.0).support > 0.0);

        // Price crosses back DOWN INTO the 23500 bin → force is RETAINED at this instant
        // because it hasn't closed below 23500 yet.
        s.on_tick(23500.0);
        assert!(s.forces(23520.0).support > 0.0, "force should be retained when price crosses back but has not closed below");

        // Price closes below 23500 -> force is wiped.
        s.on_bar_close(0.0, 0.0, 23495.0, 23485.0, 23490.0, 23520.0);
        assert_eq!(s.forces(23520.0).support, 0.0, "force should be reset when price returns and closes below");
    }

    #[test]
    fn ad_and_forces_with_move_return_close_above_reset() {
        let mut s = PriceSieve::new();
        s.on_tick(23500.0);
        // Bar closes at 23500 with selling (whale selling) → negative AD parked at 23500 bin (resistance)
        let f = s.on_bar_close(/*wd*/ -4000.0, /*rd*/ 0.0,
                               /*high*/ 23505.0, /*low*/ 23495.0, /*close*/ 23500.0,
                               /*ltp*/ 23480.0);
        assert!(f.resistance > 0.0);
        assert_eq!(f.support, 0.0);

        // Price moves AWAY to 23480
        s.on_tick(23480.0);
        assert!(s.forces(23480.0).resistance > 0.0);

        // Price returns to 23500
        s.on_tick(23500.0);
        assert!(s.forces(23480.0).resistance > 0.0, "retained before close");

        // Closes above 23500 (since ad < 0.0) -> triggers reset
        s.on_bar_close(0.0, 0.0, 23515.0, 23505.0, 23510.0, 23480.0);
        assert_eq!(s.forces(23480.0).resistance, 0.0, "resistance reset on close above");
    }

    #[test]
    fn decay_halves_around_20_bars() {
        let mut s = PriceSieve::new();
        s.on_tick(23500.0);
        s.on_bar_close(10000.0, 0.0, 23505.0, 23495.0, 23500.0, 23510.0);
        let f0 = s.forces(23510.0).support;
        for _ in 0..20 { s.bar_index += 1; }   // advance 20 bars, no new tx
        let f20 = s.forces(23510.0).support;
        let ratio = f20 / f0;
        assert!(ratio > 0.50 && ratio < 0.58, "≈50% after 20 bars, got {ratio:.3}");
    }
}
