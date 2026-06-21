mod bar;
mod bar_builder;
mod price_sieve;
mod classifier;
mod clickhouse;
mod indicators;
mod symbol_state;
mod tick;
mod warmup;

use std::collections::HashMap;
use std::env;
use std::time::{Duration, Instant};

use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::message::Message;
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::ClientConfig;
use tracing::{error, info, warn};

use ravion_events::{Tick as EventTick, Bar as EventBar, topics, SCHEMA_VERSION};
use clickhouse::ChWriter;
use symbol_state::SymbolState;

const CH_FLUSH_MS: u64 = 500;

// ── ATM Delta State ───────────────────────────────────────────────────────────
//
// Holds the most recently received ATM_CE / ATM_PE 50-tick bar deltas.
// Updated whenever a `market.bars.options` message with role ATM_CE or ATM_PE
// arrives. Consumed on every NIFTY FUTURE bar close to compute URS.
//
// Delta sign convention (matching options-intelligence):
//   call_retail_delta: positive = net retail buying (bullish FOMO)
//   put_retail_delta:  positive = net retail buying puts (bearish panic)
//   URS = future_retail_delta + call_retail_delta×0.5 − put_retail_delta×0.5
//   (0.5 accounts for ATM option delta ≈ 0.5 per lot vs future delta = 1.0)

struct AtmDeltaState {
    call_retail_delta: f64,
    call_whale_delta:  f64,
    put_retail_delta:  f64,
    put_whale_delta:   f64,
    /// epoch-seconds of last ATM_CE bar received (for staleness logging)
    last_call_ts: f64,
    /// epoch-seconds of last ATM_PE bar received
    last_put_ts:  f64,
}

impl AtmDeltaState {
    fn new() -> Self {
        Self {
            call_retail_delta: 0.0,
            call_whale_delta:  0.0,
            put_retail_delta:  0.0,
            put_whale_delta:   0.0,
            last_call_ts:      0.0,
            last_put_ts:       0.0,
        }
    }
}

// ── Option bar message (from market.bars.options) ─────────────────────────────
// We parse only the fields we need.

#[derive(serde::Deserialize)]
struct OptionBarMsg {
    role:              String,   // "ATM_CE" | "ATM_PE" | "TARGET_CE" | "TARGET_PE"
    #[serde(default)]
    bar_retail_delta:  f64,
    #[serde(default)]
    bar_whale_delta:   f64,
    #[serde(default)]
    ts:                f64,
}

// ── URS computation ───────────────────────────────────────────────────────────

/// Compute the Unified Retail Stress score and categorical signal.
///
/// URS = future_retail_delta
///       + atm_call_retail_delta × OPTION_FACTOR
///       − atm_put_retail_delta  × OPTION_FACTOR
///
/// OPTION_FACTOR = 0.5 (ATM option delta ≈ 0.5 vs future delta = 1.0).
/// This equalises the lot-physics so a 10k retail future buy has the same
/// weight as a 20k retail call buy in the URS score.
///
/// Threshold: 40,000 on normal days; 100,000 on Tuesday (NIFTY expiry day).
/// On expiry days option volume is 10× higher — raw delta inflates ~10×, so
/// the threshold scales proportionally to avoid false triggers.
fn compute_urs(
    future_retail_delta: f64,
    atm: &AtmDeltaState,
) -> (f64, &'static str) {
    const OPTION_FACTOR: f64 = 0.5;

    let urs = future_retail_delta
        + atm.call_retail_delta * OPTION_FACTOR
        - atm.put_retail_delta  * OPTION_FACTOR;

    let threshold = if is_expiry_day() { 100_000.0 } else { 40_000.0 };

    let signal = if urs > threshold {
        "PUT_ENTRY"    // all retail FOMO → price snaps down
    } else if urs < -threshold {
        "CALL_ENTRY"   // all retail panic → price snaps up
    } else {
        "NEUTRAL"
    };

    (urs, signal)
}

/// True when IST weekday is Tuesday — NIFTY weekly expiry since late 2024.
fn is_expiry_day() -> bool {
    // Use simple UTC-offset arithmetic: IST = UTC+5:30.
    // Avoid pulling in chrono::Local (which needs system tz) just for this.
    use std::time::{SystemTime, UNIX_EPOCH};
    let epoch_secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64;
    let ist_secs = epoch_secs + 5 * 3600 + 30 * 60;
    // Days since Unix epoch (Thursday = 0 in POSIX, i.e. 1970-01-01 was Thursday)
    let day_of_week = ((ist_secs / 86400) + 4) % 7; // 0=Sun, 1=Mon, 2=Tue, …
    day_of_week == 2  // Tuesday
}

/// Microbenchmark of the per-tick hot path (classify → bar build → indicator
/// compute on every 50-tick close). Run: `indicator-engine --bench [N]`.
/// Measures pure compute cost, no I/O — the number to quote for "fast code".
fn run_hotpath_bench() {
    use std::time::Instant;
    let n: u64 = env::args().nth(2).and_then(|s| s.parse().ok()).unwrap_or(5_000_000);
    let mut state = symbol_state::SymbolState::new("BENCH FUT".to_string());
    let mut ltp = 25_000.0_f64;
    let mut cum = 0.0_f64;
    let mut bars = 0u64;
    let start = Instant::now();
    for i in 0..n {
        // deterministic pseudo-walk, no rng dependency
        let step = ((((i.wrapping_mul(2654435761)) >> 13) & 0x7) as f64 - 3.5) * 0.05;
        ltp = (ltp + step).max(1.0);
        cum += 75.0 + (i & 0x3f) as f64;
        let (bid, ask) = (ltp - 0.05, ltp + 0.05);
        let trade_ltp = if i & 1 == 0 { ask } else { bid };   // alternate aggressor
        let ltq = 50.0 + (i & 0xff) as f64;
        if state.on_tick(trade_ltp, cum, bid, ask, ltq, i as f64, "t".to_string()).is_some() {
            bars += 1;
        }
    }
    let el = start.elapsed();
    println!(
        "hotpath: {} ticks → {} bars | {:.1} ns/tick | {:.0} ticks/sec | {:.3}s",
        n, bars, el.as_nanos() as f64 / n as f64, n as f64 / el.as_secs_f64(), el.as_secs_f64()
    );
}

#[tokio::main]
async fn main() {
    if env::args().any(|a| a == "--bench") {
        run_hotpath_bench();
        return;
    }
    ravion_log::init("indicator-engine");

    let brokers = env::var("REDPANDA_BROKERS").unwrap_or_else(|_| "redpanda:9092".into());
    let ch_host = env::var("CLICKHOUSE_HOST").unwrap_or_else(|_| "clickhouse".into());
    let ch_port = env::var("CLICKHOUSE_PORT").unwrap_or_else(|_| "8123".into());
    let ch_db   = env::var("CLICKHOUSE_DB").unwrap_or_else(|_| "ravion".into());
    let ch_user = env::var("CLICKHOUSE_USER").unwrap_or_else(|_| "ravion".into());
    let ch_pass = env::var("CLICKHOUSE_PASSWORD").unwrap_or_default();

    let consumer: StreamConsumer = ClientConfig::new()
        .set("bootstrap.servers", &brokers)
        .set("group.id", "indicator-engine-rust")
        .set("auto.offset.reset", "latest")
        .set("enable.auto.commit", "true")
        .create()
        .expect("consumer creation failed");

    // Subscribe to tick topics AND the option bars topic.
    // Option bars come from options-intelligence (market.bars.options) and carry
    // per-bar retail/whale deltas for ATM CE / ATM PE instruments.
    let consume_topics = &[
        topics::TICKS_UPSTOX_INDEX,
        topics::TICKS_UPSTOX_FUTURES,
        topics::BARS_OPTIONS,           // market.bars.options → ATM delta
    ];
    consumer.subscribe(consume_topics).expect("subscribe failed");
    info!("Subscribed to {:?}", consume_topics);

    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", &brokers)
        .set("linger.ms", "5")
        .set("compression.type", "lz4")
        .set("acks", "1")
        .create()
        .expect("producer creation failed");

    // Valkey connection for publishing the Sovereign Core sieve snapshot (NIFTY fut).
    let vk_url = env::var("VALKEY_URL")
        .unwrap_or_else(|_| format!("redis://:{}@valkey:6379", env::var("VALKEY_PASSWORD").unwrap_or_default()));
    let mut vkconn = match redis::Client::open(vk_url) {
        Ok(c) => redis::aio::ConnectionManager::new(c).await.ok(),
        Err(e) => { tracing::warn!("Valkey open failed (sieve publish off): {e}"); None }
    };

    // db-writer handles ClickHouse writes — indicator-engine only publishes to Redpanda
    // Keep ch for local state snapshotting only (not per-bar writes)
    let mut ch = ChWriter::new(&ch_host, &ch_port, &ch_db, &ch_user, &ch_pass);
    let http_client = reqwest::Client::new();
    let ch_sieve_url_base = format!(
        "http://{}:{}/?database={}&user={}&password={}&input_format_skip_unknown_fields=1",
        ch_host, ch_port, ch_db, ch_user, ch_pass
    );
    let mut sieve_bar_idx: u32 = 0;
    let mut states: HashMap<String, SymbolState> = HashMap::new();

    // ── Warm-start: restore indicator state from ClickHouse history ────────────
    // Eliminates 30-minute garbage window after restarts.
    info!("Starting warm-up from ClickHouse history...");
    warmup::warm_all_symbols(&mut states, vkconn.as_mut()).await;
    info!("Warm-up complete — {} symbols pre-loaded", states.len());

    // ── ATM delta state — updated on every ATM_CE / ATM_PE option bar ─────────
    let mut atm = AtmDeltaState::new();

    let mut bars_published: u64 = 0;
    let mut last_flush = Instant::now();
    let mut last_sieve_pub = Instant::now();   // throttle for the intra-bar sieve snapshot

    loop {
        if last_flush.elapsed() > Duration::from_millis(CH_FLUSH_MS) {
            ch.flush().await;
            last_flush = Instant::now();
        }

        let msg = match tokio::time::timeout(Duration::from_millis(50), consumer.recv()).await {
            Err(_)        => continue,
            Ok(Err(e))    => { error!("Kafka recv: {}", e); continue; }
            Ok(Ok(m))     => m,
        };

        let topic   = msg.topic();
        let payload = match msg.payload() {
            Some(p) => p,
            None    => continue,
        };

        // ── Option bar from options-intelligence (market.bars.options) ─────────
        // Update ATM delta state. No further processing — just cache the deltas
        // for the next FUTURE bar close.
        if topic == topics::BARS_OPTIONS {
            match serde_json::from_slice::<OptionBarMsg>(payload) {
                Ok(ob) => {
                    match ob.role.as_str() {
                        "ATM_CE" => {
                            atm.call_retail_delta = ob.bar_retail_delta;
                            atm.call_whale_delta  = ob.bar_whale_delta;
                            atm.last_call_ts      = ob.ts;
                        }
                        "ATM_PE" => {
                            atm.put_retail_delta = ob.bar_retail_delta;
                            atm.put_whale_delta  = ob.bar_whale_delta;
                            atm.last_put_ts      = ob.ts;
                        }
                        _ => {}  // TARGET_CE / TARGET_PE — not used here
                    }
                }
                Err(e) => { warn!("option bar parse: {}", e); }
            }
            continue;
        }

        // ── Market tick (index or futures) ─────────────────────────────────────
        let tick: EventTick = match serde_json::from_slice(payload) {
            Ok(t)  => t,
            Err(e) => { warn!("tick parse: {}", e); continue; }
        };

        if let Err(e) = ravion_events::check_version(tick.schema_version) {
            warn!("{e}"); continue;
        }
        if tick.ltp <= 0.0 { continue; }

        let ts_secs = tick.ts_ns as f64 / 1_000_000_000.0;

        let state = states
            .entry(tick.symbol.clone())
            .or_insert_with(|| {
                info!("new symbol: {} ({})", tick.symbol, tick.instrument_key);
                SymbolState::new(tick.symbol.clone())
            });

        if let Some(internal_bar) = state.on_tick(
            tick.ltp, tick.volume,
            tick.bid1_price, tick.ask1_price,
            tick.ltq, ts_secs,
            tick.trace_id.clone(),
        ) {
            // ── Compute URS (only on NIFTY FUT / index bars) ──────────────────
            // Futures topic = indicator of which bars are futures-class.
            // Index bars (NIFTY 50 spot) have no delta of their own —
            // we still attach URS so downstream can see the score on any bar.
            let (urs_score, urs_signal) = compute_urs(internal_bar.bar_retail_delta, &atm);

            // Convert internal bar → canonical ravion_events::Bar
            let event_bar = EventBar {
                schema_version:     SCHEMA_VERSION,
                trace_id:           internal_bar.trace_id.clone(),
                symbol:             internal_bar.symbol.clone(),
                timestamp:          internal_bar.timestamp,
                open:               internal_bar.open,
                high:               internal_bar.high,
                low:                internal_bar.low,
                close:              internal_bar.close,
                volume:             internal_bar.volume,
                net_delta:          internal_bar.net_delta,
                tick_count:         internal_bar.tick_count,
                trend_angle:        internal_bar.trend_angle,
                vector:             internal_bar.vector.clone(),
                cvd_rolling:        internal_bar.cvd_rolling,
                cvd_momentum:       internal_bar.cvd_momentum,
                cvd_momentum_color: internal_bar.cvd_momentum_color.clone(),
                cvd_zscore:         internal_bar.cvd_zscore,
                lookback_target:    internal_bar.lookback_target,
                whale_ratio:        internal_bar.whale_ratio,
                structure_high:     internal_bar.structure_high,
                structure_low:      internal_bar.structure_low,
                atr:                internal_bar.atr,
                iv_rank:            0.0,
                zscore_warmed:      internal_bar.zscore_warmed,
                wpr:                internal_bar.wpr,
                whale_net_delta:    internal_bar.whale_net_delta,
                bar_whale_vol:      internal_bar.bar_whale_vol,
                bar_retail_vol:     internal_bar.bar_retail_vol,
                bar_retail_delta:   internal_bar.bar_retail_delta,
                bar_rhs:            internal_bar.bar_rhs,
                rhs_score:          internal_bar.rhs_score,
                net_z:              internal_bar.net_z,
                avg_rhs:            internal_bar.avg_rhs,
                whale_bias:         internal_bar.whale_bias,
                whale_conviction:   internal_bar.whale_conviction,
                dg_inception_ts:    internal_bar.dg_inception_ts,
                dg_inception_dir:   internal_bar.dg_inception_dir.clone(),
                dg_p_anchor:        internal_bar.dg_p_anchor,
                dg_trapped_mass:    internal_bar.dg_trapped_mass,
                ats_live:           internal_bar.ats_live,
                ats_baseline:       internal_bar.ats_baseline,
                whale_net_delta_window: internal_bar.whale_net_delta_window,
                cvd_cumulative:    internal_bar.cvd_cumulative,
                cvd_open:          internal_bar.cvd_open,
                cvd_high:          internal_bar.cvd_high,
                cvd_low:           internal_bar.cvd_low,
                cvd_close:         internal_bar.cvd_close,
                cvd_mid_band:      internal_bar.cvd_mid_band,
                cvd_upper_band:    internal_bar.cvd_upper_band,
                cvd_lower_band:    internal_bar.cvd_lower_band,
                cvd_zscore_signal: internal_bar.cvd_zscore_signal.clone(),
                // ── URS / ATM delta ────────────────────────────────────────
                atm_call_retail_delta: atm.call_retail_delta,
                atm_call_whale_delta:  atm.call_whale_delta,
                atm_put_retail_delta:  atm.put_retail_delta,
                atm_put_whale_delta:   atm.put_whale_delta,
                urs_score,
                urs_signal:            urs_signal.to_string(),
                bar_3_high:            internal_bar.bar_3_high,
                bar_3_low:             internal_bar.bar_3_low,
                ad_z:                  internal_bar.ad_z,
            };
            publish_bar(&producer, &event_bar).await;

            // ── Sovereign Core: publish sieve bin-map for the on-chart overlay ──
            // (NIFTY future only — sieve_snapshot() is None for everything else)
            if let Some(snap) = state.sieve_snapshot() {
                let f = state.sieve_forces();
                let ts_ms = (internal_bar.timestamp * 1000.0) as i64;
                sieve_bar_idx += 1;

                // Permanent audit trail — one row per active bin per bar in ClickHouse.
                let snap_clone = snap.clone();
                let client_clone = http_client.clone();
                let url_clone = ch_sieve_url_base.clone();
                let idx = sieve_bar_idx;
                tokio::spawn(async move {
                    write_sieve_bins(&client_clone, &url_clone, ts_ms, idx, &snap_clone, f.support, f.resistance).await;
                });

                if let Some(vk) = vkconn.as_mut() {
                    let bins: Vec<_> = snap.iter()
                        .map(|(lvl, force)| serde_json::json!({"level": lvl, "force": force}))
                        .collect();
                    let payload = serde_json::json!({
                        "ts":         internal_bar.timestamp,
                        "ltp":        internal_bar.close,
                        "support":    f.support,
                        "resistance": f.resistance,
                        "bins":       bins,
                    }).to_string();
                    // Live overlay snapshot — only when there is active force to draw.
                    if !snap.is_empty() {
                        let _: redis::RedisResult<()> = redis::cmd("SETEX")
                            .arg("options:NIFTY:sieve").arg(60).arg(&payload)
                            .query_async(vk).await;
                    }
                    // Per-bar history for the on-chart hover tooltip — one entry PER bar
                    // (even empty), keyed by bar ts, capped to the last ~600 bars (a full
                    // session). Regenerates cleanly when today's ticks are replayed.
                    let _: redis::RedisResult<()> = redis::cmd("LPUSH")
                        .arg("options:NIFTY:sieve:hist").arg(&payload)
                        .query_async(vk).await;
                    let _: redis::RedisResult<()> = redis::cmd("LTRIM")
                        .arg("options:NIFTY:sieve:hist").arg(0).arg(599)
                        .query_async(vk).await;
                    let _: redis::RedisResult<()> = redis::cmd("EXPIRE")
                        .arg("options:NIFTY:sieve:hist").arg(86400)
                        .query_async(vk).await;
                }
            }

            // ClickHouse write — attach URS to internal bar first
            let mut ch_bar = internal_bar;
            ch_bar.atm_call_retail_delta = atm.call_retail_delta;
            ch_bar.atm_call_whale_delta  = atm.call_whale_delta;
            ch_bar.atm_put_retail_delta  = atm.put_retail_delta;
            ch_bar.atm_put_whale_delta   = atm.put_whale_delta;
            ch_bar.urs_score             = urs_score;
            ch_bar.urs_signal            = urs_signal.to_string();
            ch.write(ch_bar);

            bars_published += 1;
            if bars_published % 1000 == 0 {
                info!("bars_published={} symbols={} urs={:.0} signal={}",
                      bars_published, states.len(), urs_score, urs_signal);
            }
        }

        // ── Intra-bar LIVE sieve snapshot (throttled ~0.8s) ────────────────────
        // Publishes the CURRENT decayed forces vs the live ltp on every tick (not
        // only at bar close), so the on-chart S/R updates continuously as price
        // crosses and releases levels — fixing the ~55s "jumps" dad noticed.
        // Re-fetch immutably (the &mut `state` binding ended above) to satisfy the
        // borrow checker alongside the earlier `states.len()`.
        // Gate on the NIFTY-FUT symbol FIRST: otherwise the frequent NIFTY *index*
        // ticks keep resetting the shared throttle and starve the futures publish
        // (sieve only updated per-bar). Only futures ticks drive — and reset — it.
        if tick.symbol.contains("NIFTY") && tick.symbol.contains("FUT")
            && last_sieve_pub.elapsed() >= Duration::from_millis(800)
        {
            if let Some((snap, f)) = states.get(&tick.symbol).and_then(|st|
                st.sieve_snapshot().zip(st.sieve_forces_at(tick.ltp)))
            {
                if !snap.is_empty() {
                    if let Some(vk) = vkconn.as_mut() {
                        let bins: Vec<_> = snap.iter()
                            .map(|(lvl, force)| serde_json::json!({"level": lvl, "force": force}))
                            .collect();
                        let payload = serde_json::json!({
                            "ts": ts_secs, "ltp": tick.ltp,
                            "support": f.support, "resistance": f.resistance, "bins": bins,
                        }).to_string();
                        let _: redis::RedisResult<()> = redis::cmd("SETEX")
                            .arg("options:NIFTY:sieve").arg(60).arg(payload)
                            .query_async(vk).await;
                    }
                }
            }
            last_sieve_pub = Instant::now();
        }
    }
}

/// Write the per-bin sieve snapshot to ClickHouse for permanent audit.
/// One row per active bin per bar — queryable to audit exact S/R composition.
async fn write_sieve_bins(
    client: &reqwest::Client,
    ch_url_base: &str,
    ts_ms: i64,
    bar_idx: u32,
    snap: &[(i64, f64)],
    support: f64,
    resistance: f64,
) {
    if snap.is_empty() { return; }
    let url = format!(
        "{}&query=INSERT+INTO+sieve_bins+FORMAT+JSONEachRow",
        ch_url_base
    );
    let payload = snap.iter().map(|(level, force)| {
        serde_json::json!({
            "ts":         ts_ms,
            "bar_idx":    bar_idx,
            "level":      level,
            "force":      force,
            "support":    support,
            "resistance": resistance,
        }).to_string()
    }).collect::<Vec<_>>().join("\n");

    match client.post(&url).header("Content-Type","application/json").body(payload).send().await {
        Err(e) => error!("sieve_bins CH write failed: {e}"),
        Ok(r) if !r.status().is_success() => {
            let status = r.status();
            let body = r.text().await.unwrap_or_default();
            error!("sieve_bins CH insert error {status}: {body}");
        }
        Ok(_) => info!("sieve_bins written: bar_idx={bar_idx} bins={}", snap.len()),
    }
}

async fn publish_bar(producer: &FutureProducer, bar: &EventBar) {
    let value = match serde_json::to_vec(bar) {
        Ok(v)  => v,
        Err(e) => { error!("bar serialise: {}", e); return; }
    };
    let record = FutureRecord::to(topics::BARS)
        .key(bar.symbol.as_bytes())
        .payload(&value);
    if let Err((e, _)) = producer.send(record, Duration::from_secs(0)).await {
        error!("produce: {}", e);
    }
}
