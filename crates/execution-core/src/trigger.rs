/// OCO bracket registry and synthetic trigger monitor.
///
/// When trade-manager sets up an OCO bracket (pending_oco state), it publishes
/// an OcoBracket event. execution-gateway registers it here and monitors
/// Flattrade depth ticks from the `market.ticks.flattrade` Redpanda topic.
///
/// The moment a tick's LTP >= trigger price, we fire the order immediately —
/// no bar-cycle wait (saves 40-80 seconds of latency).
///
/// Pattern: V1's "Synthetic Internal Triggers" but properly isolated.
///
/// Guards inherited from V1:
///   1. Zero-trigger guard: trigger=0 means uninitialized, never fire
///   2. Post-exit cooldown: prevents stale LTP from immediately re-triggering
///   3. 5-bar timeout: cancel bracket if not filled after 5 bar boundaries
///   4. Anti-chase cap: trigger must be <= live_ltp + 5 pts (prevents chasing)

use std::sync::Arc;
use std::time::{Duration, Instant};

use dashmap::DashMap;
use serde::{Deserialize, Serialize};
use tracing::{info, warn};

/// An active OCO bracket waiting for trigger.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OcoBracket {
    pub strategy_id:    String,
    pub trace_id:       String,

    // CE leg
    pub ce_instrument:  String,   // "NFO|TOKEN"
    pub ce_trigger:     f64,      // fire BUY_CALL when CE LTP >= this
    pub ce_limit:       f64,      // limit price for the order (trigger + buffer)

    // PE leg
    pub pe_instrument:  String,
    pub pe_trigger:     f64,
    pub pe_limit:       f64,

    // Order params
    pub quantity:       i64,
    pub sl_price:       f64,
    pub signal_ts:      f64,

    // State
    pub bars_remaining: u8,       // cancel after N bars with no fill (default 5)
    pub placed_at:      f64,      // unix epoch when bracket was registered
    pub post_exit_cooldown_until: f64,  // don't fire before this timestamp
    pub fired:          bool,
}

pub type BracketRegistry = Arc<DashMap<String, OcoBracket>>;

/// Process a Flattrade depth tick against all registered brackets.
/// Returns the bracket that fired (if any) so caller can place the order.
pub fn check_trigger(
    registry:    &BracketRegistry,
    instrument:  &str,   // "NFO|TOKEN"
    ltp:         f64,
    now_ts:      f64,
) -> Option<(OcoBracket, &'static str)> {
    if ltp <= 0.0 { return None; }

    for mut entry in registry.iter_mut() {
        let b = entry.value_mut();

        if b.fired { continue; }

        // Post-exit cooldown guard
        if now_ts < b.post_exit_cooldown_until { continue; }

        // CE leg check
        if instrument == b.ce_instrument && b.ce_trigger > 0.0 {
            // Anti-chase cap: trigger must be <= ltp + 5 pts
            let effective_trigger = b.ce_trigger.min(ltp + 5.0);
            if ltp >= effective_trigger {
                info!("🔥 OCO CE TRIGGER HIT  {} ltp={:.2} trigger={:.2}",
                      b.strategy_id, ltp, effective_trigger);
                b.fired = true;
                return Some((b.clone(), "CE"));
            }
        }

        // PE leg check
        if instrument == b.pe_instrument && b.pe_trigger > 0.0 {
            let effective_trigger = b.pe_trigger.min(ltp + 5.0);
            if ltp >= effective_trigger {
                info!("🔥 OCO PE TRIGGER HIT  {} ltp={:.2} trigger={:.2}",
                      b.strategy_id, ltp, effective_trigger);
                b.fired = true;
                return Some((b.clone(), "PE"));
            }
        }
    }
    None
}

// ─────────────────────────────────────────────────────────────────────────────
// Tick-level STOP-LOSS for an OPEN position.
//
// The brain owns the stop LEVEL (initial = fill − padding, then trailed by TSL) and
// publishes it as `active_sl` in its Valkey snapshot. The gateway mirrors that level
// here and ENFORCES it on the live tick feed: the instant the held leg's LTP falls
// to/through `stop_price`, fire a square-off SELL — microseconds, not the 2-second
// brain heartbeat. The brain's own SL stays as a slower backstop; a Valkey exit-lock
// + brain-goes-FLAT-on-the-exit-fill stop the two from ever double-selling.
// ─────────────────────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StopOrder {
    pub strategy_id: String,
    pub instrument:  String,   // "NFO|TOKEN" — the long leg we hold
    pub stop_price:  f64,      // fire SELL the moment held-leg LTP <= this
    pub quantity:    i64,
    pub trace_id:    String,
    pub fired:       bool,
    pub trading_symbol: String,
    pub mode:        String,   // "SIM" or "LIVE" — from the position's entry mode

    // Trailing SL parameters
    pub entry_price: f64,
    pub highest_price: f64,    // peak LTP observed by gateway
    pub lot_size:    f64,
}

pub type StopRegistry = Arc<DashMap<String, StopOrder>>;

/// Check a depth tick against registered stops. Returns the stop that fired (once).
/// Also updates the trailing stop price dynamically on every tick.
pub fn check_stop(registry: &StopRegistry, instrument: &str, ltp: f64) -> Option<StopOrder> {
    if ltp <= 0.0 { return None; }
    for mut entry in registry.iter_mut() {
        let s = entry.value_mut();
        if s.fired || s.stop_price <= 0.0 { continue; }   // uninitialised-stop guard
        if instrument == s.instrument {
            // Update highest observed price (initialize if 0)
            if s.highest_price <= 0.0 {
                s.highest_price = s.entry_price.max(ltp);
            } else if ltp > s.highest_price {
                s.highest_price = ltp;
            }

            // Calculate dynamic trailing stop based on peak LTP
            let profit_pts = ((s.highest_price - s.entry_price) * 100.0).round() / 100.0;
            let profit_rs = profit_pts * s.lot_size;

            // Tier 1: Hard SL floor (4.0 pts below entry)
            let mut calculated_sl = s.entry_price - 4.0;

            // Tier 2: Breakeven floor (locks in entry + 1.0 pts if profit >= 4.6 pts)
            if profit_pts >= 4.6 {
                let be_sl = s.entry_price + 1.0;
                calculated_sl = calculated_sl.max(be_sl);
            }

            // Tier 3: Ramp TSL (trails peak - 4.5 pts once ₹250 profit is reached)
            if profit_rs >= 250.0 && profit_pts > 0.0 {
                let trail_sl = s.highest_price - 4.5;
                calculated_sl = calculated_sl.max(trail_sl);
            }

            // Ensure stop price only ratchets UP, never down
            if calculated_sl > s.stop_price {
                let rounded = (calculated_sl * 100.0).round() / 100.0;
                if rounded > s.stop_price {
                    s.stop_price = rounded;
                }
            }

            if ltp <= s.stop_price {
                warn!("🛑 TICK STOP HIT  {} ltp={:.2} stop={:.2} entry={:.2} peak={:.2}",
                      s.strategy_id, ltp, s.stop_price, s.entry_price, s.highest_price);
                s.fired = true;
                return Some(s.clone());
            }
        }
    }
    None
}

/// Called on each new bar event to decrement the 5-bar countdown.
/// Returns list of expired strategy_ids whose brackets should be cancelled.
pub fn tick_bar(registry: &BracketRegistry) -> Vec<String> {
    let mut expired = vec![];
    for mut entry in registry.iter_mut() {
        let b = entry.value_mut();
        if b.fired { continue; }
        if b.bars_remaining == 0 {
            warn!("⏰ OCO bracket expired (5 bars)  strategy={}", b.strategy_id);
            expired.push(b.strategy_id.clone());
        } else {
            b.bars_remaining -= 1;
        }
    }
    for id in &expired {
        registry.remove(id);
    }
    expired
}

// ─────────────────────────────────────────────────────────────────────────────
#[cfg(test)]
mod tests {
    use super::*;

    fn bracket(strategy_id: &str, ce_trigger: f64, pe_trigger: f64) -> OcoBracket {
        OcoBracket {
            strategy_id:    strategy_id.to_string(),
            trace_id:       "t1".to_string(),
            ce_instrument:  "NFO|1234".to_string(),
            ce_trigger,
            ce_limit:       ce_trigger * 1.005,
            pe_instrument:  "NFO|5678".to_string(),
            pe_trigger,
            pe_limit:       pe_trigger * 1.005,
            quantity:       75,
            sl_price:       4.0,
            signal_ts:      1_700_000_000.0,
            bars_remaining: 5,
            placed_at:      1_700_000_000.0,
            post_exit_cooldown_until: 0.0,
            fired:          false,
        }
    }

    fn reg(b: OcoBracket) -> BracketRegistry {
        let r: BracketRegistry = Arc::new(DashMap::new());
        r.insert(b.strategy_id.clone(), b);
        r
    }

    // ── check_trigger ─────────────────────────────────────────────────────

    #[test]
    fn ce_fires_at_trigger() {
        let r = reg(bracket("s1", 150.0, 140.0));
        let res = check_trigger(&r, "NFO|1234", 151.0, 0.0);
        assert!(res.is_some());
        assert_eq!(res.unwrap().1, "CE");
    }

    #[test]
    fn pe_fires_at_trigger() {
        let r = reg(bracket("s2", 150.0, 140.0));
        let res = check_trigger(&r, "NFO|5678", 142.0, 0.0);
        assert!(res.is_some());
        assert_eq!(res.unwrap().1, "PE");
    }

    #[test]
    fn no_fire_below_trigger() {
        let r = reg(bracket("s3", 150.0, 140.0));
        assert!(check_trigger(&r, "NFO|1234", 148.0, 0.0).is_none());
    }

    #[test]
    fn zero_trigger_never_fires() {
        let r = reg(bracket("s4", 0.0, 0.0));
        assert!(check_trigger(&r, "NFO|1234", 999.0, 0.0).is_none());
    }

    #[test]
    fn zero_ltp_never_fires() {
        let r = reg(bracket("s5", 150.0, 140.0));
        assert!(check_trigger(&r, "NFO|1234", 0.0, 0.0).is_none());
    }

    #[test]
    fn already_fired_no_double_fire() {
        let mut b = bracket("s6", 150.0, 140.0);
        b.fired = true;
        let r = reg(b);
        assert!(check_trigger(&r, "NFO|1234", 200.0, 0.0).is_none());
    }

    #[test]
    fn cooldown_blocks_trigger() {
        let mut b = bracket("s7", 150.0, 140.0);
        b.post_exit_cooldown_until = 9_999_999_999.0;
        let r = reg(b);
        assert!(check_trigger(&r, "NFO|1234", 200.0, 1.0).is_none());
    }

    #[test]
    fn anti_chase_cap() {
        // trigger=200, ltp=100 → effective=min(200,105)=105; 100 < 105 → no fire
        let r = reg(bracket("s8", 200.0, 0.0));
        assert!(check_trigger(&r, "NFO|1234", 100.0, 0.0).is_none());

        // ltp=200, trigger=200 → effective=min(200,205)=200; 200>=200 → fire
        let r2 = reg(bracket("s8b", 200.0, 0.0));
        assert!(check_trigger(&r2, "NFO|1234", 200.0, 0.0).is_some());
    }

    #[test]
    fn wrong_instrument_no_fire() {
        let r = reg(bracket("s9", 150.0, 0.0));
        assert!(check_trigger(&r, "NFO|9999", 999.0, 0.0).is_none());
    }

    // ── tick_bar ──────────────────────────────────────────────────────────

    // ── check_stop ────────────────────────────────────────────────────────
    fn stop(id: &str, price: f64) -> StopRegistry {
        let r: StopRegistry = Arc::new(DashMap::new());
        r.insert(id.to_string(), StopOrder {
            strategy_id: id.to_string(), instrument: "NFO|1234".to_string(),
            stop_price: price, quantity: 75, trace_id: "t".to_string(), fired: false,
            trading_symbol: "NIFTY09JUN26C23500".to_string(), mode: "SIM".to_string(),
            entry_price: price + 4.0, highest_price: price + 4.0, lot_size: 75.0,
        });
        r
    }

    #[test]
    fn stop_trailing_behavior() {
        let r: StopRegistry = Arc::new(DashMap::new());
        // Entry = 100.0, Initial Stop = 96.0 (Hard SL)
        r.insert("s1".to_string(), StopOrder {
            strategy_id: "s1".to_string(), instrument: "NFO|1234".to_string(),
            stop_price: 96.0, quantity: 75, trace_id: "t".to_string(), fired: false,
            trading_symbol: "NIFTY".to_string(), mode: "SIM".to_string(),
            entry_price: 100.0, highest_price: 100.0, lot_size: 75.0,
        });

        // 1. LTP moves to 101.0 -> no trail (profit = 1.0 < 4.6, profit_rs = 75.0 < 250)
        assert!(check_stop(&r, "NFO|1234", 101.0).is_none());
        assert_eq!(r.get("s1").unwrap().stop_price, 96.0);

        // 2. LTP moves to 104.6 -> Breakeven activated (locks in entry + 1.0 = 101.0)
        assert!(check_stop(&r, "NFO|1234", 104.6).is_none());
        assert_eq!(r.get("s1").unwrap().stop_price, 101.0);

        // 3. LTP moves to 108.0 -> Ramp TSL activated (profit_rs = 8.0 * 75 = 600 >= 250)
        // Trail stop is peak - 4.5 = 108.0 - 4.5 = 103.5.
        // calculated_sl = max(be_sl (101.0), trail_sl (103.5)) = 103.5
        assert!(check_stop(&r, "NFO|1234", 108.0).is_none());
        assert_eq!(r.get("s1").unwrap().stop_price, 103.5);

        // 4. LTP drops back to 104.0 -> no fire (104.0 > 103.5)
        assert!(check_stop(&r, "NFO|1234", 104.0).is_none());

        // 5. LTP drops to 103.0 -> fires!
        let fired = check_stop(&r, "NFO|1234", 103.0);
        assert!(fired.is_some());
        assert_eq!(fired.unwrap().stop_price, 103.5);
    }

    #[test]
    fn stop_fires_at_or_below() {
        let r = stop("s1", 150.0);
        assert!(check_stop(&r, "NFO|1234", 150.0).is_some());   // == stop
        let r2 = stop("s2", 150.0);
        assert!(check_stop(&r2, "NFO|1234", 149.5).is_some());  // < stop
    }

    #[test]
    fn stop_holds_above() {
        let r = stop("s3", 150.0);
        assert!(check_stop(&r, "NFO|1234", 150.5).is_none());
    }

    #[test]
    fn stop_wrong_instrument_or_zero() {
        let r = stop("s4", 150.0);
        assert!(check_stop(&r, "NFO|9999", 1.0).is_none());     // other leg
        let r2 = stop("s5", 0.0);
        assert!(check_stop(&r2, "NFO|1234", 1.0).is_none());    // uninitialised
        assert!(check_stop(&stop("s6", 150.0), "NFO|1234", 0.0).is_none()); // no ltp
    }

    #[test]
    fn stop_fires_once() {
        let r = stop("s7", 150.0);
        assert!(check_stop(&r, "NFO|1234", 140.0).is_some());
        assert!(check_stop(&r, "NFO|1234", 140.0).is_none());   // already fired
    }

    #[test]
    fn tick_bar_expires_at_zero() {
        let b = bracket("b1", 150.0, 0.0);  // bars_remaining=5
        let r = reg(b);
        // Ticks 1–5: decrement, no expiry
        for _ in 0..5 { assert!(tick_bar(&r).is_empty()); }
        // Tick 6: was 0, now expires
        let expired = tick_bar(&r);
        assert_eq!(expired, vec!["b1"]);
        assert!(r.is_empty());
    }

    #[test]
    fn fired_bracket_not_expired() {
        let mut b = bracket("b2", 150.0, 0.0);
        b.fired = true;
        let r = reg(b);
        for _ in 0..10 { assert!(!tick_bar(&r).contains(&"b2".to_string())); }
    }

    #[test]
    fn multiple_brackets_expire_independently() {
        let r: BracketRegistry = Arc::new(DashMap::new());
        let mut b1 = bracket("m1", 150.0, 0.0); b1.bars_remaining = 2;
        let mut b2 = bracket("m2", 160.0, 0.0); b2.bars_remaining = 4;
        r.insert("m1".to_string(), b1);
        r.insert("m2".to_string(), b2);

        tick_bar(&r); tick_bar(&r);           // m1→0, m2→2
        let e = tick_bar(&r);                 // m1 expires (was 0)
        assert!(e.contains(&"m1".to_string()));
        assert!(!e.contains(&"m2".to_string()));

        tick_bar(&r);                         // m2→0
        let e2 = tick_bar(&r);               // m2 expires
        assert!(e2.contains(&"m2".to_string()));
        assert!(r.is_empty());
    }
}
