// THROWAWAY micro-benchmark for the indicator-engine hot path (SymbolState::on_tick).
// Includes the real production modules via #[path] so we bench the exact code.
#[path = "bar.rs"]          mod bar;
#[path = "bar_builder.rs"]  mod bar_builder;
#[path = "classifier.rs"]   mod classifier;
#[path = "indicators.rs"]   mod indicators;
#[path = "price_sieve.rs"]  mod price_sieve;
#[path = "symbol_state.rs"] mod symbol_state;

use symbol_state::SymbolState;
use std::time::Instant;

fn main() {
    // NIFTY future symbol -> exercises the heaviest path (price-bin sieve enabled).
    let mut st = SymbolState::new("NSE:NIFTY-FUT".to_string());

    let n: u64 = 50_000_000;
    let mut cum_volume = 0.0_f64;
    let mut ltp = 22_000.0_f64;
    let mut ts = 1_700_000_000.0_f64;

    // Cheap deterministic LCG so the optimizer can't fold the loop away.
    let mut rng: u64 = 0x9E3779B97F4A7C15;
    let mut next = || { rng ^= rng << 13; rng ^= rng >> 7; rng ^= rng << 17; rng };

    // Warm up (let bars/indicators reach steady state) — not timed.
    for _ in 0..100_000 {
        let r = next();
        ltp += ((r & 0xFF) as f64 - 128.0) * 0.05;
        cum_volume += (r & 0x3F) as f64 + 1.0;
        ts += 0.001;
        let _ = st.on_tick(ltp, cum_volume, ltp - 0.25, ltp + 0.25,
                           (r & 0x1F) as f64 + 1.0, ts, String::new());
    }

    let start = Instant::now();
    let mut sink = 0u64; // consume result so nothing is optimized out
    for _ in 0..n {
        let r = next();
        ltp += ((r & 0xFF) as f64 - 128.0) * 0.05;
        if ltp < 100.0 { ltp = 22_000.0; }
        cum_volume += (r & 0x3F) as f64 + 1.0;
        ts += 0.001;
        if st.on_tick(ltp, cum_volume, ltp - 0.25, ltp + 0.25,
                      (r & 0x1F) as f64 + 1.0, ts, String::new()).is_some() {
            sink += 1;
        }
    }
    let elapsed = start.elapsed();

    let ns_per_tick = elapsed.as_nanos() as f64 / n as f64;
    let ticks_per_sec = n as f64 / elapsed.as_secs_f64();
    println!("ticks processed : {}", n);
    println!("bars closed     : {}", sink);
    println!("wall time       : {:.3} s", elapsed.as_secs_f64());
    println!("ns / tick       : {:.1}", ns_per_tick);
    println!("us / tick       : {:.4}", ns_per_tick / 1000.0);
    println!("ticks / sec     : {:.0} ({:.2} M/s)", ticks_per_sec, ticks_per_sec / 1e6);
}
