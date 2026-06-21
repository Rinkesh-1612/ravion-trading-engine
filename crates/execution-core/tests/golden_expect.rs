use std::sync::Arc;
use dashmap::DashMap;

use execution_core::trigger::{OcoBracket, BracketRegistry, check_trigger, tick_bar};

struct VisualLogger {
    trace: String,
}

impl VisualLogger {
    fn new() -> Self {
        Self { trace: String::new() }
    }

    fn log(&mut self, msg: &str) {
        self.trace.push_str(msg);
        self.trace.push('\n');
    }
}

fn log_registry(logger: &mut VisualLogger, registry: &BracketRegistry) {
    logger.log("Active Brackets in Registry:");
    if registry.is_empty() {
        logger.log("  [empty]");
    } else {
        let mut items: Vec<_> = registry.iter().map(|e| e.value().clone()).collect();
        items.sort_by(|a, b| a.strategy_id.cmp(&b.strategy_id));
        for b in items {
            logger.log(&format!(
                "  - {} [CE: {} trg={:.1} lim={:.1}] [PE: {} trg={:.1} lim={:.1}] qty={} bars_rem={} cooldown_until={:.1} fired={}",
                b.strategy_id, b.ce_instrument, b.ce_trigger, b.ce_limit,
                b.pe_instrument, b.pe_trigger, b.pe_limit,
                b.quantity, b.bars_remaining, b.post_exit_cooldown_until, b.fired
            ));
        }
    }
    logger.log("--------------------------------------------------------------------------------");
}

fn build_bracket(strategy_id: &str, ce_trigger: f64, pe_trigger: f64) -> OcoBracket {
    OcoBracket {
        strategy_id:    strategy_id.to_string(),
        trace_id:       "trace-id-123".to_string(),
        ce_instrument:  "NFO|57050".to_string(),
        ce_trigger,
        ce_limit:       ce_trigger + 0.5,
        pe_instrument:  "NFO|57051".to_string(),
        pe_trigger,
        pe_limit:       pe_trigger + 0.5,
        quantity:       75,
        sl_price:       4.0,
        signal_ts:      1700000000.0,
        bars_remaining: 5,
        placed_at:      1700000000.0,
        post_exit_cooldown_until: 0.0,
        fired:          false,
    }
}

#[tokio::test]
async fn test_golden_oco_expectations() {
    let mut logger = VisualLogger::new();
    let registry: BracketRegistry = Arc::new(DashMap::new());

    logger.log("================================================================================");
    logger.log("RAVION V2 — OCO TRIGGER EXPECTATION TEST RUN");
    logger.log("================================================================================");

    // ── SCENARIO 1: Happy Path & Trigger Hits ─────────────────────────────────
    logger.log("\n>>> SCENARIO 1: Happy Path Trigger Hits");
    let b1 = build_bracket("strat_s1", 150.0, 140.0);
    registry.insert(b1.strategy_id.clone(), b1);
    log_registry(&mut logger, &registry);

    logger.log("Tick: PE Leg ticks below PE Trigger (ltp=139.0)");
    let res = check_trigger(&registry, "NFO|57051", 139.0, 1700000000.0);
    logger.log(&format!("Result: {:?}", res.map(|(b, leg)| (b.strategy_id, leg))));
    
    logger.log("Tick: CE Leg ticks at CE Trigger (ltp=150.0)");
    let res = check_trigger(&registry, "NFO|57050", 150.0, 1700000000.0);
    logger.log(&format!("Result: {:?}", res.map(|(b, leg)| (b.strategy_id, leg))));
    log_registry(&mut logger, &registry);

    // Clean registry
    registry.clear();

    // ── SCENARIO 2: Cooldown Protection Guard ─────────────────────────────────
    logger.log("\n>>> SCENARIO 2: Cooldown Protection Guard");
    let mut b2 = build_bracket("strat_s2", 150.0, 140.0);
    b2.post_exit_cooldown_until = 1700000010.0; // Cooldown active until timestamp 1700000010.0
    registry.insert(b2.strategy_id.clone(), b2);
    log_registry(&mut logger, &registry);

    logger.log("Tick: tick at 1700000005.0 (ltp=155.0) — should be BLOCKED by cooldown");
    let res = check_trigger(&registry, "NFO|57050", 155.0, 1700000005.0);
    logger.log(&format!("Result: {:?}", res.map(|(b, leg)| (b.strategy_id, leg))));

    logger.log("Tick: tick at 1700000012.0 (ltp=155.0) — cooldown has EXPIRED, should fire");
    let res = check_trigger(&registry, "NFO|57050", 155.0, 1700000012.0);
    logger.log(&format!("Result: {:?}", res.map(|(b, leg)| (b.strategy_id, leg))));
    log_registry(&mut logger, &registry);

    registry.clear();

    // ── SCENARIO 3: Anti-Chase Cap Override ───────────────────────────────────
    logger.log("\n>>> SCENARIO 3: Anti-Chase Cap Override");
    let b3 = build_bracket("strat_s3", 200.0, 0.0); // CE trigger=200.0
    registry.insert(b3.strategy_id.clone(), b3);
    log_registry(&mut logger, &registry);

    logger.log("Tick: highly volatile tick jumps to ltp=180.0 (less than target trigger, should not fire)");
    let res = check_trigger(&registry, "NFO|57050", 180.0, 1700000000.0);
    logger.log(&format!("Result: {:?}", res.map(|(b, leg)| (b.strategy_id, leg))));

    logger.log("Tick: tick ticks at 196.0 (effective trigger = min(200, 196+5) = 200.0, no fire)");
    let res = check_trigger(&registry, "NFO|57050", 196.0, 1700000000.0);
    logger.log(&format!("Result: {:?}", res.map(|(b, leg)| (b.strategy_id, leg))));

    logger.log("Tick: tick ticks at 198.0 (effective trigger = min(200, 198+5) = 200.0, no fire)");
    let res = check_trigger(&registry, "NFO|57050", 198.0, 1700000000.0);
    logger.log(&format!("Result: {:?}", res.map(|(b, leg)| (b.strategy_id, leg))));

    logger.log("Tick: tick ticks at 200.0 (reaches target trigger, fires immediately)");
    let res = check_trigger(&registry, "NFO|57050", 200.0, 1700000000.0);
    logger.log(&format!("Result: {:?}", res.map(|(b, leg)| (b.strategy_id, leg))));
    log_registry(&mut logger, &registry);

    registry.clear();

    // ── SCENARIO 4: 5-Bar Timeout Countdown ────────────────────────────────────
    logger.log("\n>>> SCENARIO 4: 5-Bar Timeout Countdown");
    let b4 = build_bracket("strat_s4", 150.0, 140.0); // ce=150.0, bars_remaining=5
    registry.insert(b4.strategy_id.clone(), b4);
    log_registry(&mut logger, &registry);

    for bar_num in 1..=6 {
        logger.log(&format!("Bar tick event #{}", bar_num));
        let expired = tick_bar(&registry);
        logger.log(&format!("  Expired strategy IDs: {:?}", expired));
        log_registry(&mut logger, &registry);
    }

    registry.clear();

    // ── SCENARIO 5: Edge Cases & Multi-Leg Action ──────────────────────────────
    logger.log("\n>>> SCENARIO 5: Edge Cases & Multi-Leg Action");
    let b5 = build_bracket("strat_s5", 150.0, 140.0);
    registry.insert(b5.strategy_id.clone(), b5);
    log_registry(&mut logger, &registry);

    logger.log("Tick: Wrong instrument tick (instrument='NFO|99999' ltp=200.0)");
    let res = check_trigger(&registry, "NFO|99999", 200.0, 1700000000.0);
    logger.log(&format!("Result: {:?}", res.map(|(b, leg)| (b.strategy_id, leg))));

    logger.log("Tick: Zero LTP tick (instrument='NFO|57050' ltp=0.0)");
    let res = check_trigger(&registry, "NFO|57050", 0.0, 1700000000.0);
    logger.log(&format!("Result: {:?}", res.map(|(b, leg)| (b.strategy_id, leg))));

    logger.log("Tick: Valid PE tick (ltp=145.0) — fires successfully");
    let res = check_trigger(&registry, "NFO|57051", 145.0, 1700000000.0);
    logger.log(&format!("Result: {:?}", res.map(|(b, leg)| (b.strategy_id, leg))));
    log_registry(&mut logger, &registry);

    logger.log("Tick: duplicate tick on fired bracket — should NOT double fire");
    let res = check_trigger(&registry, "NFO|57051", 146.0, 1700000000.0);
    logger.log(&format!("Result: {:?}", res.map(|(b, leg)| (b.strategy_id, leg))));

    logger.log("================================================================================");
    logger.log("RAVION V2 — END OF EXPECTATION RUN");
    logger.log("================================================================================");

    // ── Golden Parity Assertions ─────────────────────────────────────────────
    let expectation_path = std::path::Path::new("tests/expectations/oco_triggers.expect");
    
    if std::env::var("UPDATE_EXPECT").is_ok() {
        std::fs::create_dir_all("tests/expectations").expect("Failed to create expectations dir");
        std::fs::write(expectation_path, &logger.trace).expect("Failed to write expectation file");
        println!("Golden expectation file updated successfully!");
    } else {
        let expected = std::fs::read_to_string(expectation_path)
            .expect("Expectation file not found. Run with UPDATE_EXPECT=1 to generate it.");
        
        if expected != logger.trace {
            panic!(
                "\nGolden expectation file MISMATCH!\n\
                 If this change is intentional, run with:\n\
                 UPDATE_EXPECT=1 cargo test --test golden_expect\n\n\
                 DIFF:\n\
                 --- EXPECTED ---\n\
                 {}\n\
                 --- ACTUAL ---\n\
                 {}\n",
                expected, logger.trace
            );
        }
    }
}
