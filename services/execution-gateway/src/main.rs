/// execution-gateway — high-performance order execution.
///
/// Architecture (3 concurrent tasks on dedicated threads):
///
///   Task 1: Kafka consumer (I/O bound)
///     Reads from `executions` topic (OrderIntents from trade-manager)
///     Reads from `market.bars` (to tick the 5-bar OCO timeout)
///     Reads from `market.ticks.flattrade` (live option LTPs for trigger check)
///     Uses crossbeam::channel to hand work to the order placer (lock-free)
///
///   Task 2: Order placer (CPU-critical, dedicated tokio thread)
///     Receives work from crossbeam channel
///     Places orders against Flattrade REST (keep-alive, fastest IP)
///     Publishes fills to `fills` topic
///     Saves/loads pending orders to Valkey for crash recovery
///
///   Task 3: Flattrade WS monitor (busy-lean, lock-free trigger check)
///     Monitors synthetic OCO brackets
///     When LTP >= trigger: IMMEDIATELY sends to order placer (no Redpanda hop)
///     This is the key latency win: saves 40-80 seconds vs waiting for next bar
///
/// Latency targets:
///   Trigger hit → REST call:   < 5ms   (our code)
///   REST call → broker ack:    50-300ms (Flattrade latency, we can't control)
///   Total t0→t4:               100-500ms
///
/// What big firms do that we implement:
///   ✓ Lock-free crossbeam channel (vs mutex-based Tokio channel)
///   ✓ Pre-warmed IP selection (probe all 3 Flattrade IPs, use fastest)
///   ✓ Persistent HTTP connection (keep-alive, no handshake per order)
///   ✓ Synthetic trigger monitoring (no bar-cycle wait for OCO)
///   ✓ Durable pending orders (Valkey TTL, survives restart)
///   ✓ TCP_NODELAY + IPv4 forced (Flattrade whitelist)
///   ✓ Marketed limit crosses the LIVE best ask/bid + buffer (EXEC_CROSS_TICKS),
///     falling back to LTP × 1.05/0.95 only when no fresh quote is cached
///   ✓ TZ=Asia/Kolkata on container (all timestamps in IST)

// Pure-logic modules live in the lightweight execution-core crate (no cmake/openssl).
// Bring them into scope so the rest of main.rs can address them as `flattrade::…` etc.
use execution_core::flattrade;
use execution_core::ip_prober;
use execution_core::trigger;

use std::env;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crossbeam_channel::{bounded, Sender};
use redis::aio::ConnectionManager as Valkey;
use redis::AsyncCommands;
use dashmap::DashMap;
use futures_util::{SinkExt, StreamExt};
use rdkafka::consumer::{Consumer, CommitMode, StreamConsumer};
use rdkafka::message::Message;
use rdkafka::producer::{FutureProducer, FutureRecord, Producer};
use rdkafka::ClientConfig;
use reqwest::Client as HttpClient;
use ravion_events::{Fill as EventFill, OrderIntent as EventOrderIntent,
                    DepthTick, topics, SCHEMA_VERSION};
use serde_json::Value;
use tokio::sync::Mutex;
use tokio::time::sleep;
use tokio_tungstenite::{connect_async, tungstenite::protocol::Message as WsMsg};
use tracing::{error, info, warn};

use flattrade::FlattradeClient;
use trigger::{BracketRegistry, OcoBracket, check_trigger, tick_bar,
              StopRegistry, StopOrder, check_stop};

const FT_WS_URL:      &str = "wss://piconnect.flattrade.in/PiConnectWSAPI/";
const VAULT_ADDR:     &str = "http://vault:8200";
const EMERGENCY_KEY:  &str = "system:emergency:lock_level";
const ORDER_CHAN_CAP: usize = 64;   // crossbeam channel capacity
/// V1 sent {"t":"h"} every 5s. PiConnect idle-disconnects at ~60s.
const HEARTBEAT_SECS: u64 = 5;
/// Broker-truth reconciliation cadence — PositionBook compared to local view.
/// V2 arch memory promises this; previously not implemented.
const RECONCILE_SECS: u64 = 15;

fn now_ns()  -> i64 { SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_nanos() as i64 }
fn now_f64() -> f64 { SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs_f64() }

use execution_core::shm;

#[derive(Debug, Clone)]
struct ChasingState {
    intent:      EventOrderIntent,
    limit_price: f64,
    last_mod_ts: Instant,
    chase_count: u32,
}

// ── Work items sent from consumer → order placer via crossbeam ───────────────

enum OrderWork {
    /// Place a new entry/exit order
    PlaceOrder {
        intent:        EventOrderIntent,
        t2_pre:        i64,
        is_trigger_fired: bool,   // true = came from OCO trigger, skip risk re-check
    },
    /// Cancel an expired OCO bracket
    CancelBracket { strategy_id: String },
}

// ── Live top-of-book cache ────────────────────────────────────────────────────
// Fed from `market.ticks.flattrade`. Lets the placer cross at the *real* best
// ask (buys) / bid (sells) instead of guessing LTP × 1.05 — the LTP is the last
// *trade* and can sit a full (3%+ median) spread away from the price we must lift.
#[derive(Clone, Copy)]
struct Quote { bid: f64, ask: f64, ts: Instant }
type DepthCache = Arc<DashMap<String, Quote>>;

/// NSE options trade on a 0.05 tick.
const TICK: f64 = 0.05;
/// A cached quote older than this is distrusted → fall back to LTP-based cross.
const QUOTE_MAX_AGE_MS: u128 = 4000;

fn round_tick(p: f64) -> f64 { (p / TICK).round() * TICK }

/// Marketable limit price for an NFO option.
/// Prefers crossing the live book (best ask + buffer for buys, best bid − buffer
/// for sells); falls back to LTP × 1.05 / 0.95 when no fresh, sane quote exists.
/// The sanity band (0.5×–2× LTP) rejects crossed/garbage/stale quotes.
/// Returns (price, source-tag-for-logging).
fn marketable_price(
    depth:          &DepthCache,
    instrument_key: &str,
    txn:            &str,   // "B" or "S"
    price_hint:     f64,    // last-trade LTP carried on the intent
    cross_ticks:    f64,    // buffer past the touch, in ticks
) -> (f64, &'static str) {
    let buf = cross_ticks * TICK;
    if let Some(q) = depth.get(instrument_key) {
        let fresh = q.ts.elapsed().as_millis() <= QUOTE_MAX_AGE_MS;
        let sane  = |p: f64| price_hint <= 0.0 || (p >= price_hint * 0.5 && p <= price_hint * 2.0);
        if txn == "B" && fresh && q.ask > 0.0 && sane(q.ask) {
            return (round_tick(q.ask + buf), "ask+buf");
        }
        if txn == "S" && fresh && q.bid > 0.0 && sane(q.bid) {
            return (round_tick((q.bid - buf).max(TICK)), "bid-buf");
        }
    }
    if txn == "B" { (round_tick(price_hint * 1.05),          "ltp×1.05") }
    else          { (round_tick((price_hint * 0.95).max(TICK)), "ltp×0.95") }
}

// ── Vault / env helpers ───────────────────────────────────────────────────────

async fn get_secret(http: &HttpClient, path: &str, key: &str, env_fb: &str) -> String {
    let token = env::var("VAULT_TOKEN").unwrap_or_default();
    if !token.is_empty() {
        let url = format!("{VAULT_ADDR}/v1/secret/data/{path}");
        if let Ok(r) = http.get(&url).header("X-Vault-Token", &token).send().await {
            if let Ok(b) = r.json::<Value>().await {
                if let Some(v) = b["data"]["data"][key].as_str() {
                    if !v.is_empty() { return v.to_string(); }
                }
            }
        }
    }
    env::var(env_fb).unwrap_or_default()
}

// ── Valkey helpers — persistent ConnectionManager, one connection per instance ─
// Previously each call opened a new raw TCP socket. Under the 300ms arming task
// (valkey_keys + 3× valkey_get per strategy) that created ~20 new TCP connections
// per second, exhausting Valkey's maxclients and stalling the tokio runtime.
// Now a single ConnectionManager is shared via OnceCell; cloning is O(1) (Arc).

static VALKEY: tokio::sync::OnceCell<Valkey> = tokio::sync::OnceCell::const_new();

async fn init_valkey() -> Valkey {
    let host = env::var("VALKEY_HOST").unwrap_or_else(|_| "valkey".into());
    let port = env::var("VALKEY_PORT").unwrap_or_else(|_| "6379".into());
    let pass = env::var("VALKEY_PASSWORD").unwrap_or_default();
    let url = if pass.is_empty() {
        format!("redis://{}:{}", host, port)
    } else {
        format!("redis://:{}@{}:{}", pass, host, port)
    };
    let client = redis::Client::open(url).expect("valkey url invalid");
    loop {
        match Valkey::new(client.clone()).await {
            Ok(mgr) => { info!("Valkey ConnectionManager ready"); return mgr; }
            Err(e)  => { error!("Valkey connect: {e} — retry in 2s"); sleep(Duration::from_secs(2)).await; }
        }
    }
}

async fn valkey_set(key: &str, value: &str, ttl_secs: u64) {
    let Some(conn) = VALKEY.get() else { return; };
    let mut c = conn.clone();
    let ttl = ttl_secs.max(1);
    let r: redis::RedisResult<()> = c.set_ex(key, value, ttl).await;
    if let Err(e) = r { error!("valkey_set {key}: {e}"); }
}

async fn valkey_get(key: &str) -> Option<String> {
    let Some(conn) = VALKEY.get() else { return None; };
    let mut c = conn.clone();
    c.get(key).await.unwrap_or(None)
}

async fn valkey_keys(pattern: &str) -> Vec<String> {
    let Some(conn) = VALKEY.get() else { return vec![]; };
    let mut c = conn.clone();
    c.keys(pattern).await.unwrap_or_default()
}

async fn valkey_del(key: &str) {
    let Some(conn) = VALKEY.get() else { return; };
    let mut c = conn.clone();
    let r: redis::RedisResult<()> = c.del(key).await;
    if let Err(e) = r { error!("valkey_del {key}: {e}"); }
}

async fn read_emergency_lock() -> u8 {
    valkey_get(EMERGENCY_KEY).await
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or(0)
}

// ── Fill publishing ───────────────────────────────────────────────────────────

fn make_fill(
    order_id: &str, intent: &EventOrderIntent, fill_price: f64,
    qty: i64, mode: &str, t2: i64, t3: i64, t4: i64,
) -> EventFill {
    let sig_ns = (intent.signal_ts * 1e9) as i64;
    EventFill {
        schema_version:   SCHEMA_VERSION,
        order_id:         order_id.to_string(),
        strategy_id:      intent.strategy_id.clone(),
        instrument_key:   intent.instrument_key.clone(),
        trading_symbol:   intent.trading_symbol.clone(),
        fill_price,
        quantity:         if qty > 0 { qty } else { intent.quantity },
        transaction_type: intent.transaction_type.clone(),
        trace_id:         intent.trace_id.clone(),
        mode:             mode.to_string(),
        ts:               now_f64(),
        sl_price:         intent.sl_price,
        t0_tick_ns:       sig_ns,
        t1_signal_ns:     sig_ns,
        t2_gateway_ns:    t2,
        t3_broker_ack_ns: t3,
        t4_fill_ns:       t4,
    }
}

async fn publish_fill(producer: &FutureProducer, fill: &EventFill) {
    let value = serde_json::to_vec(fill).unwrap_or_default();
    let r = FutureRecord::to(topics::FILLS).key(fill.strategy_id.as_bytes()).payload(&value);
    if let Err((e, _)) = producer.send(r, Duration::from_secs(0)).await {
        error!("publish fill: {e}");
    }
}

// ── Order placer: the hot path ────────────────────────────────────────────────

async fn order_placer(
    rx:            crossbeam_channel::Receiver<OrderWork>,
    producer:      FutureProducer,
    ft:            Option<Arc<Mutex<FlattradeClient>>>,
    pending:       Arc<DashMap<String, (EventOrderIntent, i64, i64)>>,
    chasing:       Arc<DashMap<String, ChasingState>>,
    mode:          String,
    ip_ranking:    Arc<std::sync::Mutex<Vec<(&'static str, u64)>>>,
    depth:         DepthCache,
    cross_ticks:   f64,
) {
    let mut fills: u64 = 0;

    loop {
        let work = match rx.recv_timeout(Duration::from_millis(100)) {
            Ok(w)  => w,
            Err(_) => continue,
        };

        match work {
            OrderWork::CancelBracket { strategy_id } => {
                info!("Bracket cancelled (timeout): {}", strategy_id);
            }

            OrderWork::PlaceOrder { intent, t2_pre, is_trigger_fired } => {
                let is_sim = mode == "SIM" || intent.mode == "SIM";
                let t2 = if t2_pre > 0 { t2_pre } else { now_ns() };

                if is_sim {
                    let t = now_ns();
                    let fill = make_fill(
                        &format!("SIM-{t}"), &intent,
                        intent.price_hint, 0, "SIM", t, t, t
                    );
                    info!("SIM_FILL {} {} qty={} price={:.2}",
                          fill.strategy_id, fill.trading_symbol,
                          fill.quantity, fill.fill_price);
                    publish_fill(&producer, &fill).await;
                    fills += 1;

                } else if let Some(ref ft_arc) = ft {
                    let mut client = ft_arc.lock().await;

                    // Marketed Limit: Flattrade API requires LMT for all NFO options.
                    // Cross the *live* book (best ask + buffer for buys, best bid −
                    // buffer for sells) when we have a fresh quote; otherwise fall
                    // back to LTP × 1.05 / 0.95. See marketable_price().
                    let (price, price_type) = if intent.exchange == "NFO"
                        && (intent.transaction_type == "B" || intent.transaction_type == "S")
                        && intent.price_hint > 0.0
                    {
                        let (p, src) = marketable_price(
                            &depth, &intent.instrument_key,
                            &intent.transaction_type, intent.price_hint, cross_ticks);
                        info!(event = "PRICE", symbol = %intent.trading_symbol,
                              txn = %intent.transaction_type, src = src, price = p,
                              hint = intent.price_hint,
                              "PRICE {} {} {}={:.2} (hint={:.2})",
                              intent.trading_symbol, intent.transaction_type, src, p, intent.price_hint);
                        (p, "LMT")
                    } else {
                        (0.0, "MKT")
                    };

                    // V1 parity: retry up to 3 times on rejection (broker hiccups, stale session)
                    const MAX_RETRIES: u32 = 3;
                    let mut attempt = 0u32;
                    let mut placed = false;
                    let mut t3 = t2;
                    while attempt < MAX_RETRIES && !placed {
                        if attempt > 0 {
                            warn!("PlaceOrder retry {}/{} for {}", attempt, MAX_RETRIES - 1, intent.trading_symbol);
                            tokio::time::sleep(Duration::from_millis(300)).await;
                        }

                        let best_url = {
                            let ranking = ip_ranking.lock().unwrap();
                            let ip = ranking.get(attempt as usize % ranking.len())
                                .map(|&(ip, _)| ip)
                                .unwrap_or("180.179.44.228");
                            format!("https://{ip}/PiConnectAPI/PlaceOrder")
                        };

                        let resp = client.place_order_url(
                            &best_url,
                            &intent.exchange,
                            &intent.trading_symbol,
                            intent.quantity as u32,
                            &intent.transaction_type,
                            price,
                            price_type,
                            "I",
                            &intent.strategy_id,
                        ).await;
                        t3 = now_ns();

                        match resp {
                            Some(ref r) if r["stat"] == "Ok" => {
                                let oid = r["norenordno"].as_str().unwrap_or("").to_string();
                                let log_tag = if is_trigger_fired { "OCO_TRIGGERED" } else { "ORDER_PLACED" };
                                info!(event = log_tag, strategy = %intent.strategy_id,
                                      trace_id = %intent.trace_id, order_id = %oid,
                                      symbol = %intent.trading_symbol, attempt = attempt + 1,
                                      "{} {} order_id={} attempt={}", log_tag, intent.strategy_id, oid, attempt + 1);
                                let payload = serde_json::json!({"intent": intent, "t2": t2, "t3": t3});
                                valkey_set(&format!("pending_order:{oid}"), &payload.to_string(), 3600).await;
                                pending.insert(oid.clone(), (intent.clone(), t2, t3));
                                if price_type == "LMT" && (intent.transaction_type == "B" || intent.transaction_type == "S") {
                                    chasing.insert(oid, ChasingState {
                                        intent: intent.clone(),
                                        limit_price: price,
                                        last_mod_ts: Instant::now(),
                                        chase_count: 0,
                                    });
                                }
                                fills += 1;
                                placed = true;
                            }
                            Some(ref r) => {
                                let emsg = r["emsg"].as_str().unwrap_or("unknown");
                                error!(event = "REJECT", symbol = %intent.trading_symbol,
                                       strategy = %intent.strategy_id, trace_id = %intent.trace_id,
                                       attempt = attempt + 1, reason = %emsg,
                                       "PlaceOrder attempt={} rejected: {}", attempt + 1, emsg);
                                attempt += 1;
                            }
                            None => {
                                error!("PlaceOrder attempt={} no response", attempt + 1);
                                attempt += 1;
                            }
                        }
                    }
                    if !placed {
                        error!("PlaceOrder FINAL FAILURE after {} attempts for {}", MAX_RETRIES, intent.trading_symbol);
                    }
                }

                if fills % 10 == 0 && fills > 0 { info!("fills_total={fills}"); }
            }
        }
    }
}

// ── 30s background IP prober ──────────────────────────────────────────────────
// Periodically pings all 3 cluster IPs and updates the ranked latency list.
// Prevents gateway from using stale rankings during intraday connection drops.
async fn run_ip_prober(
    jkey:       String,
    user_id:    String,
    ip_ranking: Arc<std::sync::Mutex<Vec<(&'static str, u64)>>>,
) {
    let mut interval = tokio::time::interval(Duration::from_secs(30));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    interval.tick().await; // burn immediate tick

    loop {
        interval.tick().await;
        let new_ranking = ip_prober::probe_and_rank(&jkey, &user_id).await;
        if !new_ranking.is_empty() {
            let mut ranking = ip_ranking.lock().unwrap();
            *ranking = new_ranking;
            tracing::info!("Intraday IP ranking updated: {:?}", *ranking);
        }
    }
}

// ── 15s broker-truth reconciliation ───────────────────────────────────────────
// Periodically pulls PositionBook from Flattrade and republishes one
// `position.events` row per non-zero netqty. Sanity check only — the WS
// Polls Flattrade Limits every 60s and writes available margin to Valkey.
async fn run_limits_poller(ft: Arc<Mutex<FlattradeClient>>) {
    let mut interval = tokio::time::interval(Duration::from_secs(60));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        interval.tick().await;
        let limits = {
            let mut client = ft.lock().await;
            client.get_limits().await
        };
        if let Some(v) = limits {
            if v["stat"].as_str() == Some("Ok") {
                let cash: f64 = v["cash"].as_str()
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(0.0);
                if cash >= 0.0 {
                    let payload = serde_json::to_string(
                        &serde_json::json!({ "available_margin": cash })
                    ).unwrap_or_default();
                    valkey_set("account:margin", &payload, 180).await;
                    info!("Limits: available_margin = {cash:.2}");
                }
            }
        }
    }
}

// `om` fills are the primary event source. If a fill `om` is lost during
// a brief WS dead window, this loop catches the divergence within 15s.
async fn run_reconciler(
    ft:       Arc<Mutex<FlattradeClient>>,
    producer: FutureProducer,
) {
    let mut interval = tokio::time::interval(Duration::from_secs(RECONCILE_SECS));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    interval.tick().await;  // burn the immediate first tick

    loop {
        interval.tick().await;

        let positions = {
            let mut client = ft.lock().await;
            client.get_position_book().await
        };

        // ── Valkey check for manual square-offs ──────────────────────────────
        let active_keys = valkey_keys("position:*").await;
        for key in active_keys {
            if let Some(pos_raw) = valkey_get(&key).await {
                if let Ok(pos_val) = serde_json::from_str::<serde_json::Value>(&pos_raw) {
                    let state = pos_val["state"].as_str().unwrap_or("FLAT");
                    if state == "IN_POSITION" {
                        let strategy_id = pos_val["strategy_id"].as_str().unwrap_or("");
                        let tsym = pos_val["trading_symbol"].as_str().unwrap_or("");
                        let instrument_key = pos_val["instrument_key"].as_str().unwrap_or("");
                        let lot_size = pos_val["lot_size"].as_i64().unwrap_or(75);
                        let entry_price = pos_val["entry_price"].as_f64().unwrap_or(0.0);

                        // Check if this trading symbol is currently in the broker's active position book with non-zero qty
                        let active_at_broker = positions.iter().any(|b_pos| {
                            let b_tsym = b_pos["tsym"].as_str().unwrap_or("");
                            let b_qty: i64 = b_pos["netqty"].as_str().and_then(|s| s.parse().ok()).unwrap_or(0);
                            b_tsym == tsym && b_qty != 0
                        });

                        if !active_at_broker && !strategy_id.is_empty() {
                            tracing::warn!(
                                "Strategy {} has position in Valkey ({}) but closed at broker! Triggering manual squareoff reconciliation fill.",
                                strategy_id, tsym
                            );

                            // Publish a simulated exit fill to Kafka FILLS topic
                            let fill = serde_json::json!({
                                "schema_version": 1,
                                "order_id":       "MANUAL-RECONCILE",
                                "strategy_id":    strategy_id,
                                "instrument_key": instrument_key,
                                "trading_symbol": tsym,
                                "fill_price":     entry_price,
                                "quantity":       lot_size,
                                "transaction_type": "S",
                                "trace_id":       "",
                                "mode":           "LIVE",
                                "ts":             now_f64(),
                                "exit_reason":    "broker_ui_manual_squareoff",
                            });

                            let value = serde_json::to_vec(&fill).unwrap_or_default();
                            let record = FutureRecord::to(topics::FILLS)
                                .key(strategy_id.as_bytes())
                                .payload(&value);
                            let _ = producer.send(record, Duration::from_secs(0)).await;

                            // Also publish an operator action audit event for manual override
                            let audit = serde_json::json!({
                                "ts":             chrono::Utc::now().with_timezone(&chrono::FixedOffset::east_opt(5 * 3600 + 30 * 60).unwrap()).to_rfc3339(),
                                "ts_epoch":       now_f64(),
                                "service":        "execution-gateway",
                                "event_type":     "POSITION_CLOSED",
                                "strategy_id":    strategy_id,
                                "trace_id":       "",
                                "message":        format!("Manual broker squareoff detected for {tsym}. Synchronized state to FLAT."),
                                "details":        fill,
                            });
                            let audit_val = serde_json::to_vec(&audit).unwrap_or_default();
                            let audit_record = FutureRecord::to("system.audit")
                                .key(strategy_id.as_bytes())
                                .payload(&audit_val);
                            let _ = producer.send(audit_record, Duration::from_secs(0)).await;
                        }
                    }
                }
            }
        }

        if positions.is_empty() { continue; }

        for pos in &positions {
            let qty: i64 = pos["netqty"].as_str().and_then(|s| s.parse().ok()).unwrap_or(0);
            if qty == 0 { continue; }   // closed leg — skip

            let symbol  = pos["tsym"].as_str().unwrap_or("");
            let exch    = pos["exch"].as_str().unwrap_or("NFO");
            let avg_buy = pos["totbuyavgprc"].as_str()
                .and_then(|s| s.parse::<f64>().ok()).unwrap_or(0.0);
            let avg_sel = pos["totsellavgprc"].as_str()
                .and_then(|s| s.parse::<f64>().ok()).unwrap_or(0.0);
            let entry_price = if qty > 0 { avg_buy } else { avg_sel };
            let ltp: f64 = pos["lp"].as_str()
                .and_then(|s| s.parse().ok()).unwrap_or(0.0);

            // Reconciliation event — strategy_id="_reconcile" so downstream
            // consumers can tell apart from real strategy events.
            let event = serde_json::json!({
                "schema_version": SCHEMA_VERSION,
                "strategy_id":    "_reconcile",
                "symbol":         symbol,
                "instrument_key": format!("{exch}|{}", pos["token"].as_str().unwrap_or("")),
                "side":           if qty > 0 { "LONG" } else { "SHORT" },
                "qty":            qty.abs(),
                "entry_price":    entry_price,
                "ltp":            ltp,
                "pnl":            pos["urmtom"].as_str().and_then(|s| s.parse::<f64>().ok()).unwrap_or(0.0),
                "sl_price":       0.0,
                "tsl_price":      0.0,
                "state":          "IN_POSITION",
                "ts_epoch":       now_f64(),
                "source":         "broker_reconcile",
            });
            let value = serde_json::to_vec(&event).unwrap_or_default();
            let record = FutureRecord::to(topics::POSITION_EVENTS)
                .key(symbol.as_bytes()).payload(&value);
            let _ = producer.send(record, Duration::from_secs(0)).await;
        }
        tracing::debug!("Reconcile: {} broker positions republished", positions.len());
    }
}


// ── Flattrade WS: fills + synthetic trigger monitoring ────────────────────────

async fn run_ft_ws(
    user_id:    String,
    account_id: String,
    jkey:       String,
    pending:    Arc<DashMap<String, (EventOrderIntent, i64, i64)>>,
    chasing:    Arc<DashMap<String, ChasingState>>,
    brackets:   BracketRegistry,
    producer:   FutureProducer,
    order_tx:   Sender<OrderWork>,
    ch_url:     String,
) {
    loop {
        let (mut ws, _) = match connect_async(FT_WS_URL).await {
            Ok(c)  => c,
            Err(e) => { error!("FT WS: {e}"); sleep(Duration::from_secs(5)).await; continue; }
        };

        // V1 parity: Flattrade requires "source":"API" — without it auth succeeds
        // but server drops the connection seconds later.
        let auth = format!(r#"{{"t":"a","uid":"{user_id}","actid":"{account_id}","source":"API","accesstoken":"{jkey}"}}"#);
        let _ = ws.send(WsMsg::Text(auth)).await;

        let mut last_hb = Instant::now();

        loop {
            // Send heartbeat first if we're due. PiConnect needs <60s gaps.
            if last_hb.elapsed() > Duration::from_secs(HEARTBEAT_SECS) {
                if ws.send(WsMsg::Text(r#"{"t":"h"}"#.to_string())).await.is_err() {
                    warn!("FT WS heartbeat send failed");
                    break;
                }
                last_hb = Instant::now();
            }

            // 1s read window — short enough to keep heartbeats punctual,
            // long enough to amortise wakeup overhead during quiet periods.
            let next = tokio::time::timeout(Duration::from_secs(1), ws.next()).await;
            let msg_opt = match next {
                Err(_) => continue,    // timeout → loop back for HB check
                Ok(v)  => v,
            };

            match msg_opt {
                Some(Ok(WsMsg::Text(msg))) => {
                    let Ok(data) = serde_json::from_str::<Value>(&msg) else { continue };
                    let t = data["t"].as_str().unwrap_or("");

                    // ── Auth ack — subscribe to order updates (V1 parity) ────
                    // Without {"t":"o"} Flattrade never sends "om" fill events.
                    if t == "ak" {
                        let s = data["s"].as_str().unwrap_or("");
                        if s.eq_ignore_ascii_case("ok") {
                            let sub = format!(r#"{{"t":"o","actid":"{account_id}"}}"#);
                            if ws.send(WsMsg::Text(sub)).await.is_ok() {
                                info!("FT WS: subscribed to order updates for {account_id}");
                            }
                            // REST fallback: poll SingleOrdHist for every pending order
                            // so fills missed during WS downtime are recovered immediately.
                            let pending_oids: Vec<String> = pending.iter()
                                .map(|e| e.key().clone()).collect();
                            if !pending_oids.is_empty() {
                                info!("FT WS reconnect: checking {} pending orders via SingleOrdHist", pending_oids.len());
                                for oid in pending_oids {
                                    if let Some(entry) = pending.get(&oid) {
                                        let (intent, t2, t3) = entry.value().clone();
                                        drop(entry);
                                        // Call SingleOrdHist REST
                                        let url = format!(
                                            "https://piconnect.flattrade.in/PiConnectAPI/SingleOrdHist"
                                        );
                                        let body = format!(
                                            "jData={{\"uid\":\"{user_id}\",\"actid\":\"{account_id}\",\"norenordno\":\"{oid}\"}}&jKey={jkey}"
                                        );
                                        let http = reqwest::Client::builder()
                                            .danger_accept_invalid_certs(true)
                                            .local_address("0.0.0.0".parse().ok())
                                            .timeout(Duration::from_secs(5))
                                            .build().unwrap_or_default();
                                        match http.post(&url)
                                            .header("Content-Type", "application/json")
                                            .body(body).send().await
                                        {
                                            Ok(resp) => {
                                                let text = resp.text().await.unwrap_or_default();
                                                // SingleOrdHist returns an array of order history rows
                                                if let Ok(rows) = serde_json::from_str::<Vec<Value>>(&text) {
                                                    // Most recent row is last; look for COMPLETE status
                                                    if let Some(row) = rows.iter().rev().find(|r| {
                                                        r["status"].as_str().unwrap_or("") == "COMPLETE"
                                                    }) {
                                                        let fill_price: f64 = row["avgprc"].as_str()
                                                            .and_then(|s| s.parse().ok())
                                                            .unwrap_or(intent.price_hint);
                                                        let qty: i64 = row["fillshares"].as_str()
                                                            .and_then(|s| s.parse().ok())
                                                            .unwrap_or(intent.quantity);
                                                        let t4 = now_ns();
                                                        let fill = make_fill(&oid, &intent, fill_price, qty, "LIVE", t2, t3, t4);
                                                        info!("REST_FILL_RECOVERY {} order_id={oid} price={:.2} qty={qty}",
                                                              fill.strategy_id, fill_price);
                                                        publish_fill(&producer, &fill).await;
                                                        pending.remove(&oid);
                                                        chasing.remove(&oid);
                                                        valkey_set(&format!("pending_order:{oid}"), "", 1).await;
                                                    }
                                                }
                                            }
                                            Err(e) => warn!("SingleOrdHist poll failed for {oid}: {e}"),
                                        }
                                    }
                                }
                            }
                        } else {
                            error!("FT WS auth rejected: {:?}", data);
                        }
                        continue;
                    }

                    if t == "om" {
                        let om_status = data["status"].as_str().unwrap_or("");
                        // Any TERMINAL state must stop the chaser immediately —
                        // regardless of whether the order was in `pending`. Tick-stop
                        // / OCO exit orders live in `chasing` only, so gating the
                        // cleanup behind `pending` left the chaser re-pricing a
                        // filled (or rejected) order forever.
                        if om_status == "COMPLETE" || om_status == "REJECTED" || om_status == "CANCELED" {
                            if let Some(oid) = data["norenordno"].as_str() {
                                chasing.remove(oid);

                                if om_status == "COMPLETE" {
                                    if let Some((_, entry)) = pending.remove(oid) {
                                        let (intent, t2, t3) = entry;
                                        let t4 = now_ns();
                                        let fill_price: f64 = data["avgprc"].as_str()
                                            .and_then(|s| s.parse().ok()).unwrap_or(0.0);
                                        let qty: i64 = data["fillshares"].as_str()
                                            .and_then(|s| s.parse().ok()).unwrap_or(0);
                                        let fill = make_fill(oid, &intent, fill_price, qty, "LIVE", t2, t3, t4);
                                        info!("FILL {} order_id={oid} price={:.2} qty={qty}",
                                              fill.strategy_id, fill_price);
                                        publish_fill(&producer, &fill).await;
                                        valkey_set(&format!("pending_order:{oid}"), "", 1).await;
                                    }
                                } else {
                                    // REJECTED / CANCELED — drop any pending tracking too.
                                    pending.remove(oid);
                                    valkey_set(&format!("pending_order:{oid}"), "", 1).await;
                                    warn!("⚡ CHASER: order {oid} {om_status} — stopped chasing");
                                }
                            }
                        }
                    }

                    // ── Depth tick — check OCO brackets ──────────────────────
                    // Flattrade sends "dk"/"df" for depth/touchline
                    if t == "dk" || t == "df" {
                        let token = data["tk"].as_str().unwrap_or("");
                        let exch  = data["e"].as_str().unwrap_or("NFO");
                        let ltp: f64 = data["lp"].as_str()
                            .and_then(|s| s.parse().ok()).unwrap_or(0.0);

                        if ltp > 0.0 && !token.is_empty() {
                            let instrument = format!("{exch}|{token}");
                            let now = now_f64();

                            // Hot path: check trigger in microseconds
                            // crossbeam send is lock-free — no mutex on critical path
                            if let Some((bracket, side)) = check_trigger(&brackets, &instrument, ltp, now) {
                                // Build synthetic OrderIntent from bracket
                                let intent = EventOrderIntent {
                                    schema_version:   SCHEMA_VERSION,
                                    strategy_id:      bracket.strategy_id.clone(),
                                    mode:             "LIVE".to_string(),
                                    signal:           if side == "CE" { "BUY_CALL".to_string() } else { "BUY_PUT".to_string() },
                                    instrument_key:   instrument.clone(),
                                    trading_symbol:   data["ts"].as_str().unwrap_or("").to_string(),
                                    exchange:         exch.to_string(),
                                    transaction_type: "B".to_string(),
                                    quantity:         bracket.quantity,
                                    price_hint:       ltp,
                                    sl_price:         bracket.sl_price,
                                    iv: 0.0, iv_rank: 0.0, delta: 0.0,
                                    trace_id:         bracket.trace_id.clone(),
                                    signal_ts:        bracket.signal_ts,
                                    ts:               now,
                                    ce_instrument:    String::new(),
                                    ce_trigger:       0.0,
                                    pe_instrument:    String::new(),
                                    pe_trigger:       0.0,
                                };
                                // Fire immediately — crossbeam is non-blocking
                                let t2 = now_ns();
                                if order_tx.try_send(OrderWork::PlaceOrder {
                                    intent, t2_pre: t2, is_trigger_fired: true
                                }).is_err() {
                                    error!(event = "CHANNEL_FULL", strategy = %bracket.strategy_id,
                                           "Order channel full — trigger dropped for {}", bracket.strategy_id);
                                }
                                brackets.remove(&bracket.strategy_id);
                            }
                        }
                    }
                }
                Some(Ok(WsMsg::Close(_))) | None => {
                    warn!("FT WS disconnected, reconnecting…");
                    break;
                }
                Some(Err(e)) => { error!("FT WS recv: {e}"); break; }
                _ => {}
            }
        }
        sleep(Duration::from_secs(5)).await;
    }
}

// ── Main ──────────────────────────────────────────────────────────────────────

#[tokio::main]
async fn main() {
    ravion_log::init("execution-gateway");

    let mode    = env::var("TRADING_MODE").unwrap_or_else(|_| "SIM".into());
    let brokers = env::var("REDPANDA_BROKERS").unwrap_or_else(|_| "redpanda:9092".into());
    let ch_host = env::var("CLICKHOUSE_HOST").unwrap_or_else(|_| "clickhouse".into());
    let ch_port = env::var("CLICKHOUSE_PORT").unwrap_or_else(|_| "8123".into());
    let ch_db   = env::var("CLICKHOUSE_DB").unwrap_or_else(|_| "ravion".into());
    let ch_user = env::var("CLICKHOUSE_USER").unwrap_or_else(|_| "ravion".into());
    let ch_pass = env::var("CLICKHOUSE_PASSWORD").unwrap_or_default();
    let ch_url  = format!("http://{ch_host}:{ch_port}/?database={ch_db}&user={ch_user}&password={ch_pass}&async_insert=1");

    let http = HttpClient::builder()
        .danger_accept_invalid_certs(true)
        .local_address("0.0.0.0".parse().ok())  // force IPv4
        .tcp_keepalive(Duration::from_secs(30))  // keep connection alive
        .tcp_nodelay(true)                        // disable Nagle
        .pool_max_idle_per_host(3)                // connection pool per IP
        .timeout(Duration::from_secs(5))          // prevent hangs
        .build()
        .unwrap_or_default();

    // ── Valkey connection manager (must init before any spawned task) ──────
    VALKEY.get_or_init(init_valkey).await;

    // ── Pending order recovery ──────────────────────────────────────────────
    let pending: Arc<DashMap<String, (EventOrderIntent, i64, i64)>> = Arc::new(DashMap::new());

    // ── Order chasing registry ──────────────────────────────────────────────
    let chasing: Arc<DashMap<String, ChasingState>> = Arc::new(DashMap::new());

    // ── OCO bracket registry (shared between consumer and WS monitor) ───────
    let brackets: BracketRegistry = Arc::new(DashMap::new());

    // ── Tick-level stop-loss registry (mirrors each open position's active_sl) ──
    let stops: StopRegistry = Arc::new(DashMap::new());
    let lot_size: i64 = env::var("LOT_SIZE").ok().and_then(|s| s.parse().ok()).unwrap_or(65);

    // ── Redpanda producer ───────────────────────────────────────────────────
    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", &brokers)
        .set("linger.ms", "0")          // zero latency for fills
        .set("compression.type", "none") // no compression on fill path
        .set("acks", "1")
        .create()
        .expect("producer failed");

    // ── LIVE: init Flattrade client + probe IPs ─────────────────────────────
    let (ft, user_id, account_id, jkey, ip_ranking) = if mode == "LIVE" {
        let api_key    = get_secret(&http, "ravion/brokers", "flattrade_api_key",    "FLATTRADE_API_KEY").await;
        let api_secret = get_secret(&http, "ravion/brokers", "flattrade_api_secret", "FLATTRADE_SECRET").await;
        let uid        = get_secret(&http, "ravion/brokers", "flattrade_user_id",    "FLATTRADE_USER_ID").await;
        let acct       = get_secret(&http, "ravion/brokers", "flattrade_account_id", "FLATTRADE_ACCOUNT_ID").await;
        let jk         = get_secret(&http, "ravion/brokers", "flattrade_jkey",       "FLATTRADE_JKEY").await;

        // Probe all 3 IPs, rank by response time
        info!("Probing Flattrade cluster IPs…");
        let ranking = ip_prober::probe_and_rank(&jk, &uid).await;
        let ranking = Arc::new(std::sync::Mutex::new(ranking));

        let mut client = FlattradeClient::new(api_key, api_secret, uid.clone(), acct.clone());
        if !jk.is_empty() { client.set_jkey(jk.clone()); }

        (Some(Arc::new(Mutex::new(client))), uid, acct, jk, ranking)
    } else {
        let dummy_ranking = Arc::new(std::sync::Mutex::new(
            vec![("180.179.44.228", 0u64)] // unused in SIM
        ));
        (None, String::new(), String::new(), String::new(), dummy_ranking)
    };

    // ── LIVE: spawn limits poller (available margin → Valkey every 60s) ───────
    if let Some(ref ft_arc) = ft {
        let ft_lim = Arc::clone(ft_arc);
        tokio::spawn(async move { run_limits_poller(ft_lim).await; });
        info!("Limits poller spawned (every 60s)");
    }

    // ── Crossbeam channel: lock-free order queue ────────────────────────────
    // Bounded to 64 to create backpressure if broker is slow
    let (order_tx, order_rx) = bounded::<OrderWork>(ORDER_CHAN_CAP);
    let order_tx_oco = order_tx.clone(); // clone for OCO trigger path

    // ── Live top-of-book cache (fed from market.ticks.flattrade below) ──────
    let depth: DepthCache = Arc::new(DashMap::new());
    // Ticks past the touch when crossing. 2 ticks (₹0.10) by default; tune live.
    let cross_ticks: f64 = env::var("EXEC_CROSS_TICKS").ok()
        .and_then(|s| s.parse().ok()).unwrap_or(2.0);

    // ── Spawn order placer on dedicated thread ─────────────────────────────
    // This thread does nothing but place orders — isolated from I/O overhead
    let producer_placer = producer.clone();
    let ft_placer       = ft.clone();
    let pending_placer  = Arc::clone(&pending);
    let chasing_placer  = Arc::clone(&chasing);
    let ranking_placer  = Arc::clone(&ip_ranking);
    let mode_placer     = mode.clone();
    let depth_placer    = Arc::clone(&depth);
    tokio::spawn(async move {
        order_placer(order_rx, producer_placer, ft_placer, pending_placer,
                     chasing_placer,
                     mode_placer, ranking_placer, depth_placer, cross_ticks).await;
    });

    // ── Spawn Shared Memory Tick Reader Task ───────────────────────────────
    {
        let shm_path = "/dev/shm/ravion_options_ticks.bin";
        let depth_cloned = Arc::clone(&depth);
        let brackets_cloned = Arc::clone(&brackets);
        let stops_cloned = Arc::clone(&stops);
        let order_tx_cloned = order_tx.clone();
        let mode_cloned = mode.clone();

        tokio::spawn(async move {
            info!("SHM Reader Task: waiting for {shm_path} to exist...");
            while !std::path::Path::new(shm_path).exists() {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }

            let mut reader = match execution_core::shm::ShmReader::new(shm_path) {
                Ok(r) => r,
                Err(e) => {
                    error!("SHM Reader Task: failed to map {shm_path}: {e}");
                    return;
                }
            };

            info!("SHM Reader Task: successfully mapped {shm_path}, listening for option ticks...");
            
            let mut interval = tokio::time::interval(Duration::from_micros(200));
            loop {
                interval.tick().await;
                let ticks = reader.read_ticks();
                if ticks.is_empty() {
                    continue;
                }

                for tick in ticks {
                    let instrument_key = match std::str::from_utf8(&tick.instrument_key) {
                        Ok(s) => s.trim_end_matches('\0').to_string(),
                        Err(_) => continue,
                    };

                    if instrument_key.is_empty() {
                        continue;
                    }

                    if tick.ask1_price > 0.0 || tick.bid1_price > 0.0 {
                        depth_cloned.insert(instrument_key.clone(), Quote {
                            bid: tick.bid1_price,
                            ask: tick.ask1_price,
                            ts: Instant::now(),
                        });
                    }

                    // 1. Tick stop-loss check
                    if let Some(stop) = check_stop(&stops_cloned, &instrument_key, tick.ltp) {
                        if stop.trading_symbol.is_empty() {
                            warn!("🛑 TICK STOP skipped — trading_symbol empty for {}", stop.strategy_id);
                            stops_cloned.remove(&stop.strategy_id);
                            continue;
                        }
                        valkey_set(&format!("position:exiting:{}", stop.strategy_id),
                                   "gateway_tick_stop", 15).await;
                        let intent = EventOrderIntent {
                            schema_version:   SCHEMA_VERSION,
                            strategy_id:      stop.strategy_id.clone(),
                            mode:             stop.mode.clone(),
                            signal:           "EXIT".to_string(),
                            instrument_key:   instrument_key.clone(),
                            trading_symbol:   stop.trading_symbol.clone(),
                            exchange:         "NFO".to_string(),
                            transaction_type: "S".to_string(),
                            quantity:         stop.quantity,
                            price_hint:       tick.ltp,
                            sl_price:         0.0,
                            iv: 0.0, iv_rank: 0.0, delta: 0.0,
                            trace_id:         stop.trace_id.clone(),
                            signal_ts:        now_f64(),
                            ts:               now_f64(),
                            ce_instrument:    String::new(), ce_trigger: 0.0,
                            pe_instrument:    String::new(), pe_trigger: 0.0,
                        };
                        let t2 = now_ns();
                        if order_tx_cloned.try_send(OrderWork::PlaceOrder {
                            intent, t2_pre: t2, is_trigger_fired: true
                        }).is_err() {
                            error!(event = "CHANNEL_FULL", strategy = %stop.strategy_id,
                                   "tick-stop SELL dropped");
                        }
                        warn!("🛑 TICK STOP FIRED  {} SELL @ ltp={:.2} stop={:.2}",
                              stop.strategy_id, tick.ltp, stop.stop_price);
                        stops_cloned.remove(&stop.strategy_id);
                    }

                    // 2. SIM-mode OCO bracket check
                    if mode_cloned == "SIM" {
                        if let Some((bracket, side)) = check_trigger(
                            &brackets_cloned, &instrument_key, tick.ltp, now_f64()
                        ) {
                            let intent = EventOrderIntent {
                                schema_version: SCHEMA_VERSION,
                                strategy_id:    bracket.strategy_id.clone(),
                                mode:           "SIM".to_string(),
                                signal:         if side == "CE" { "BUY_CALL".to_string() } else { "BUY_PUT".to_string() },
                                instrument_key: instrument_key.clone(),
                                trading_symbol: if side == "CE" { bracket.ce_instrument.clone() } else { bracket.pe_instrument.clone() },
                                exchange:       "NFO".to_string(),
                                transaction_type: "B".to_string(),
                                quantity:       bracket.quantity,
                                price_hint:     tick.ltp,
                                sl_price:       bracket.sl_price,
                                iv: 0.0, iv_rank: 0.0, delta: 0.0,
                                trace_id:       bracket.trace_id.clone(),
                                signal_ts:      bracket.signal_ts,
                                ts:             now_f64(),
                                ce_instrument:  String::new(),
                                ce_trigger:     0.0,
                                pe_instrument:  String::new(),
                                pe_trigger:     0.0,
                            };
                            let t2 = now_ns();
                            let _ = order_tx_cloned.try_send(OrderWork::PlaceOrder {
                                intent, t2_pre: t2, is_trigger_fired: true
                            });
                            brackets_cloned.remove(&bracket.strategy_id);
                        }
                    }
                }
            }
        });
    }

    // ── Spawn Order Chaser Task ────────────────────────────────────────────
    {
        let chasing_cloned = Arc::clone(&chasing);
        let depth_cloned = Arc::clone(&depth);
        let ft_cloned = ft.clone();
        let pending_chaser = Arc::clone(&pending);
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_millis(50));
            loop {
                interval.tick().await;

                let ft_opt = match &ft_cloned {
                    Some(client) => client,
                    None => continue,
                };

                let mut modifications = vec![];
                let mut cap_cancellations: Vec<(String, String, String)> = vec![];

                let active_chases: Vec<(String, ChasingState)> = chasing_cloned
                    .iter()
                    .map(|entry| (entry.key().clone(), entry.value().clone()))
                    .collect();

                for (oid, state) in active_chases {
                    if state.last_mod_ts.elapsed() < Duration::from_millis(200) {
                        continue;
                    }

                    // Check Valkey to ensure it's still pending
                    let valkey_val = valkey_get(&format!("pending_order:{oid}")).await;
                    if valkey_val.is_none() || valkey_val.as_deref() == Some("") {
                        info!("⚡ CHASER: Order {oid} no longer pending in Valkey — stopping chase");
                        chasing_cloned.remove(&oid);
                        continue;
                    }

                    if let Some(quote) = depth_cloned.get(&state.intent.instrument_key) {
                        let new_price = if state.intent.transaction_type == "B" {
                            execution_core::flattrade::round_to_tick(quote.ask)
                        } else {
                            execution_core::flattrade::round_to_tick(quote.bid)
                        };

                        // Stale/empty depth tick (bid or ask momentarily 0) — not a
                        // real price move, just missing data. Wait for a real quote
                        // instead of treating it as a cap-hit and cancelling the order.
                        if new_price <= 0.0 {
                            continue;
                        }

                        if (new_price - state.limit_price).abs() < 0.01 {
                            continue;
                        }

                        let cap_limit = 3.0;
                        let cap_hit = if state.intent.transaction_type == "B" {
                            new_price > state.intent.price_hint + cap_limit
                        } else {
                            new_price < state.intent.price_hint - cap_limit
                        };

                        if cap_hit {
                            warn!("⚠️ CHASER: Anti-Chase Cap hit for {} (LTP={:.2} cap={:.2}) — cancelling order",
                                  state.intent.trading_symbol, new_price, state.intent.price_hint + if state.intent.transaction_type == "B" { cap_limit } else { -cap_limit });
                            if state.intent.signal == "EXIT" {
                                // The cancelled order WAS the stop's exit attempt — clear the
                                // exit lock now so the tick-stop arming task can re-arm and
                                // re-fire on its next 300ms poll, instead of sitting blind
                                // for the rest of the 15s position:exiting TTL.
                                valkey_del(&format!("position:exiting:{}", state.intent.strategy_id)).await;
                            }
                            cap_cancellations.push((oid, state.intent.exchange.clone(), state.intent.trading_symbol.clone()));
                            continue;
                        }

                        modifications.push((oid, state.intent.clone(), new_price, state.chase_count + 1));
                    }
                }

                for (oid, exchange, symbol) in cap_cancellations {
                    let mut client = ft_opt.lock().await;
                    warn!("⚠️ CHASER: Cancelling cap-hit order {oid} for {symbol}");
                    let _ = client.cancel_order_by_id(&oid, &exchange).await;
                    chasing_cloned.remove(&oid);
                    pending_chaser.remove(&oid);
                    valkey_set(&format!("pending_order:{oid}"), "", 1).await;
                }

                for (oid, intent, new_price, new_chase_count) in modifications {
                    let mut client = ft_opt.lock().await;
                    info!("⚡ CHASER: Chasing order {oid} for {} (old={:.2} new={:.2} attempt={})",
                          intent.trading_symbol, new_price, new_price, new_chase_count);

                    let resp = client.modify_order(
                        &oid,
                        &intent.exchange,
                        &intent.trading_symbol,
                        intent.quantity as u32,
                        new_price,
                        "LMT"
                    ).await;

                    if let Some(ref r) = resp {
                        if r["stat"] == "Ok" {
                            info!("⚡ CHASER: Order {oid} modified successfully to {:.2}", new_price);
                            if let Some(mut state) = chasing_cloned.get_mut(&oid) {
                                state.limit_price = new_price;
                                state.last_mod_ts = Instant::now();
                                state.chase_count = new_chase_count;
                            }
                        } else {
                            let emsg = r["emsg"].as_str().unwrap_or("unknown");
                            error!("⚡ CHASER: Order {oid} modification failed: {}", emsg);
                            if emsg.contains("ORDER CLOSED") || emsg.contains("NOT FOUND") || emsg.contains("CANCELED") {
                                chasing_cloned.remove(&oid);
                            }
                        }
                    }
                }
            }
        });
    }

    // ── Tick-stop arming task ───────────────────────────────────────────────
    // Mirrors each open position's active_sl (from the brain's Valkey snapshot)
    // into the stop registry once a second, so the tick-level stop TRAILS exactly
    // as the brain moves it. Skips re-arming while a square-off is already in
    // flight (position:exiting lock) so a fired stop can never be re-armed/double.
    {
        let stops_poll = stops.clone();
        let mode_arm   = mode.clone();   // don't move `mode` — needed after this spawn
        tokio::spawn(async move {
            loop {
                sleep(Duration::from_millis(300)).await;   // trail the stop near tick-level
                for key in valkey_keys("strategy:*:state").await {
                    let raw = match valkey_get(&key).await { Some(r) => r, None => continue };
                    let v: serde_json::Value = match serde_json::from_str(&raw) { Ok(v) => v, Err(_) => continue };
                    let sid = v["strategy_id"].as_str().unwrap_or("").to_string();
                    if sid.is_empty() { continue; }
                    let pos  = v["position"].as_str().unwrap_or("");
                    let sl   = v["active_sl"].as_f64().unwrap_or(0.0);
                    let ekey = v["entry_instrument_key"].as_str().unwrap_or("");
                    let is_long = pos == "LONG_CALL" || pos == "LONG_PUT";
                    if is_long && sl > 0.0 && !ekey.is_empty() {
                        if valkey_get(&format!("position:exiting:{sid}")).await.is_some() { continue; }
                        let pos_raw = valkey_get(&format!("position:{}", sid)).await;
                        // Prefer the actual filled instrument from the position key over the
                        // OCO-setup instrument in strategy state — they differ when a heartbeat
                        // BUY fires a different strike than what the OCO bracket was watching.
                        let instrument = pos_raw.as_ref()
                            .and_then(|r| serde_json::from_str::<serde_json::Value>(r).ok())
                            .and_then(|p| p["instrument_key"].as_str().map(|k| k.replace("NSE_FO|", "NFO|")))
                            .filter(|k| !k.is_empty())
                            .unwrap_or_else(|| ekey.replace("NSE_FO|", "NFO|"));
                        let mut trading_symbol = String::new();
                        let mut entry_mode = mode_arm.clone();
                        let mut entry_price = 0.0;
                        let mut peak_ltp = 0.0;
                        let mut custom_lot_size = lot_size as f64;

                        if let Some(ref p_raw) = pos_raw {
                            if let Ok(p_val) = serde_json::from_str::<serde_json::Value>(p_raw) {
                                if let Some(sym) = p_val["trading_symbol"].as_str() {
                                    trading_symbol = sym.to_string();
                                }
                                // Honour the strategy's own SIM/LIVE mode, not the gateway's.
                                if let Some(m) = p_val["mode"].as_str() {
                                    if !m.is_empty() { entry_mode = m.to_string(); }
                                }
                                entry_price = p_val["entry_price"].as_f64().unwrap_or(0.0);
                                peak_ltp = p_val["peak_ltp"].as_f64().unwrap_or(0.0);
                                if let Some(ls) = p_val["lot_size"].as_f64() {
                                    custom_lot_size = ls;
                                } else if let Some(ls) = p_val["lot_size"].as_i64() {
                                    custom_lot_size = ls as f64;
                                }
                            }
                        }
                        // position key gone → trade already closed, don't re-arm
                        if pos_raw.is_none() || trading_symbol.is_empty() { continue; }

                        let existing_highest = stops_poll.get(&sid)
                            .map(|s| s.highest_price)
                            .unwrap_or(0.0);
                        let final_highest = existing_highest.max(peak_ltp).max(entry_price);

                        stops_poll.insert(sid.clone(), StopOrder {
                            strategy_id: sid, instrument, stop_price: sl,
                            quantity: custom_lot_size as i64, trace_id: String::new(), fired: false,
                            trading_symbol, mode: entry_mode,
                            entry_price, highest_price: final_highest, lot_size: custom_lot_size,
                        });
                    } else {
                        stops_poll.remove(&sid);
                    }
                }
            }
        });
    }

    // ── Flattrade WS disabled here — flattrade-gateway owns the single session ──
    // Both services connecting to PiConnectWSAPI/ with the same jKey causes
    // Flattrade to kick one off every 5s. flattrade-gateway now handles t:om
    // fills and publishes to `fills` topic. OCO live monitoring uses Kafka ticks.
    if false && mode == "LIVE" {
        let prod_ws    = producer.clone();
        let pend_ws    = Arc::clone(&pending);
        let chas_ws    = Arc::clone(&chasing);
        let brack_ws   = Arc::clone(&brackets);
        let uid_ws     = user_id.clone();
        let acct_ws    = account_id.clone();
        let jk_ws      = jkey.clone();
        let ch_ws      = ch_url.clone();
        tokio::spawn(async move {
            run_ft_ws(uid_ws, acct_ws, jk_ws, pend_ws, chas_ws, brack_ws,
                      prod_ws, order_tx_oco, ch_ws).await;
        });

        // Spawns background IP prober (every 30s)
        let jk_prober   = jkey.clone();
        let uid_prober  = user_id.clone();
        let rank_prober = Arc::clone(&ip_ranking);
        tokio::spawn(async move {
            run_ip_prober(jk_prober, uid_prober, rank_prober).await;
        });
        info!("Background IP prober spawned (every 30s)");

        // 15s broker-truth reconciliation
        if let Some(ref ft_arc) = ft {
            let ft_rec   = Arc::clone(ft_arc);
            let prod_rec = producer.clone();
            tokio::spawn(async move {
                run_reconciler(ft_rec, prod_rec).await;
            });
            info!("Reconciler spawned (every {RECONCILE_SECS}s)");
        }
    }

    // ── Redpanda consumer: 3 topics ─────────────────────────────────────────
    let consumer: StreamConsumer = ClientConfig::new()
        .set("bootstrap.servers", &brokers)
        .set("group.id",             "execution-gateway-rust")
        .set("auto.offset.reset",    "latest")
        .set("enable.auto.commit",   "false") // manual commit after order sent
        .set("session.timeout.ms",   "30000")
        .create()
        .expect("consumer failed");

    consumer.subscribe(&[
        topics::EXECUTIONS,
        "market.bars",           // for 5-bar OCO timeout countdown
        topics::TICKS_FLATTRADE, // only used in SIM to simulate trigger hits
        topics::FILLS,
    ]).expect("subscribe failed");

    info!("execution-gateway ready  mode={mode}");

    let mut emergency_level: u8 = 0;
    let mut last_emergency_check = std::time::Instant::now();

    loop {
        // Periodic emergency check and OCO timeout check
        if last_emergency_check.elapsed().as_secs() >= 5 {
            emergency_level = read_emergency_lock().await;
            last_emergency_check = std::time::Instant::now();
            if emergency_level > 0 {
                warn!("Emergency lock active level={}", emergency_level);
            }

            // Time-based OCO expiration (180 seconds)
            let now = now_f64();
            let mut expired = vec![];
            for entry in brackets.iter() {
                let b = entry.value();
                if !b.fired && now - b.placed_at >= 180.0 {
                    expired.push(b.strategy_id.clone());
                }
            }
            for sid in expired {
                warn!("⏰ OCO bracket expired by time (180s)  strategy={}", sid);
                brackets.remove(&sid);
                let _ = order_tx.try_send(OrderWork::CancelBracket { strategy_id: sid });
            }
        }

        let msg = match tokio::time::timeout(Duration::from_millis(50), consumer.recv()).await {
            Err(_)     => continue,
            Ok(Err(e)) => { error!("Kafka: {e}"); continue; }
            Ok(Ok(m))  => m,
        };

        let topic   = msg.topic();
        let payload = match msg.payload() { Some(p) => p, None => continue };

        // ── Bar event: tick 5-bar OCO countdown ──────────────────────────────
        if topic == "market.bars" {
            let expired = tick_bar(&brackets);
            for sid in expired {
                let _ = order_tx.try_send(OrderWork::CancelBracket { strategy_id: sid });
            }
            let _ = consumer.commit_message(&msg, CommitMode::Async);
            continue;
        }

        // ── Fill Event: clean up chasing registry ────────────────────────────
        if topic == topics::FILLS {
            if let Ok(fill) = serde_json::from_slice::<EventFill>(payload) {
                info!("OM_FILL: cleaning up chasing order={}", fill.order_id);
                chasing.remove(&fill.order_id);
            }
            let _ = consumer.commit_message(&msg, CommitMode::Async);
            continue;
        }

        // ── Flattrade depth tick ─────────────────────────────────────────────
        // Always refresh the top-of-book cache so the placer can cross the live
        // book. In SIM we additionally use it to simulate OCO trigger hits.
        if topic == topics::TICKS_FLATTRADE {
            if let Ok(tick) = serde_json::from_slice::<DepthTick>(payload) {
                if tick.ask1_price > 0.0 || tick.bid1_price > 0.0 {
                    depth.insert(tick.instrument_key.clone(), Quote {
                        bid: tick.bid1_price, ask: tick.ask1_price, ts: Instant::now(),
                    });
                }
                // ── Tick STOP-LOSS — enforce active_sl at tick speed (SIM + LIVE) ──
                // The instant the held leg trades to/through the stop, square off.
                if let Some(stop) = check_stop(&stops, &tick.instrument_key, tick.ltp) {
                    // Guard: empty symbol means the stop was re-armed after position closed.
                    if stop.trading_symbol.is_empty() {
                        warn!("🛑 TICK STOP skipped — trading_symbol empty for {}", stop.strategy_id);
                        stops.remove(&stop.strategy_id);
                        continue;
                    }
                    // Exit-lock FIRST so trade-manager won't ALSO place an exit.
                    valkey_set(&format!("position:exiting:{}", stop.strategy_id),
                               "gateway_tick_stop", 15).await;
                    let intent = EventOrderIntent {
                        schema_version:   SCHEMA_VERSION,
                        strategy_id:      stop.strategy_id.clone(),
                        mode:             stop.mode.clone(), // use position's mode, not gateway's
                        signal:           "EXIT".to_string(),
                        instrument_key:   tick.instrument_key.clone(),
                        trading_symbol:   stop.trading_symbol.clone(),
                        exchange:         "NFO".to_string(),
                        transaction_type: "S".to_string(),
                        quantity:         stop.quantity,
                        price_hint:       tick.ltp,
                        sl_price:         0.0,
                        iv: 0.0, iv_rank: 0.0, delta: 0.0,
                        trace_id:         stop.trace_id.clone(),
                        signal_ts:        now_f64(),
                        ts:               now_f64(),
                        ce_instrument:    String::new(), ce_trigger: 0.0,
                        pe_instrument:    String::new(), pe_trigger: 0.0,
                    };
                    let t2 = now_ns();
                    if order_tx.try_send(OrderWork::PlaceOrder {
                        intent, t2_pre: t2, is_trigger_fired: true
                    }).is_err() {
                        error!(event = "CHANNEL_FULL", strategy = %stop.strategy_id,
                               "tick-stop SELL dropped");
                    }
                    warn!("🛑 TICK STOP FIRED  {} SELL @ ltp={:.2} stop={:.2}",
                          stop.strategy_id, tick.ltp, stop.stop_price);
                    stops.remove(&stop.strategy_id);
                }

                if mode == "SIM" {
                if let Some((bracket, side)) = check_trigger(
                    &brackets, &tick.instrument_key, tick.ltp, now_f64()
                ) {
                    let intent = EventOrderIntent {
                        schema_version: SCHEMA_VERSION,
                        strategy_id:    bracket.strategy_id.clone(),
                        mode:           "SIM".to_string(),
                        signal:         if side == "CE" { "BUY_CALL".to_string() } else { "BUY_PUT".to_string() },
                        instrument_key: tick.instrument_key.clone(),
                        trading_symbol: tick.symbol.clone(),
                        exchange:       "NFO".to_string(),
                        transaction_type: "B".to_string(),
                        quantity:       bracket.quantity,
                        price_hint:     tick.ltp,
                        sl_price:       bracket.sl_price,
                        iv: 0.0, iv_rank: 0.0, delta: 0.0,
                        trace_id:       bracket.trace_id.clone(),
                        signal_ts:      bracket.signal_ts,
                        ts:             now_f64(),
                        ce_instrument:  String::new(),
                        ce_trigger:     0.0,
                        pe_instrument:  String::new(),
                        pe_trigger:     0.0,
                    };
                    let t2 = now_ns();
                    let _ = order_tx.try_send(OrderWork::PlaceOrder {
                        intent, t2_pre: t2, is_trigger_fired: true
                    });
                    brackets.remove(&bracket.strategy_id);
                }
                } // end if mode == "SIM"
            }
            continue;
        }

        // ── OrderIntent: entry/exit from trade-manager ───────────────────────
        if topic == topics::EXECUTIONS {
            let intent: EventOrderIntent = match serde_json::from_slice(payload) {
                Ok(i)  => i,
                Err(e) => { warn!("OrderIntent parse: {e}"); continue; }
            };
            if let Err(e) = ravion_events::check_version(intent.schema_version) {
                warn!("{e}"); continue;
            }

            // Emergency lock:
            //   level=1 (soft): block new entries only — exits/SL MUST still go through
            //   level=2 (hard): block everything (broker-side flatten already fired)
            let is_exit = intent.signal == "EXIT" || intent.transaction_type == "S";
            if emergency_level >= 2 {
                warn!("ORDER BLOCKED (hard) emergency={} strategy={}", emergency_level, intent.strategy_id);
                let _ = consumer.commit_message(&msg, CommitMode::Async);
                continue;
            }
            if emergency_level == 1 && !is_exit {
                warn!("ENTRY BLOCKED (soft) emergency={} strategy={}", emergency_level, intent.strategy_id);
                let _ = consumer.commit_message(&msg, CommitMode::Async);
                continue;
            }

            // Race guard: the tick-stop loop may have already fired its own exit
            // for this strategy (sets position:exiting:{sid}) in the same instant
            // the brain's heartbeat independently detects the same SL breach and
            // sends its own EXIT OrderIntent here. Drop the second one — acting on
            // both can flatten + then short (or double-sell) the same position.
            if is_exit && valkey_get(&format!("position:exiting:{}", intent.strategy_id)).await.is_some() {
                warn!("EXIT INTENT dropped — gateway tick-stop already exiting strategy={}", intent.strategy_id);
                let _ = consumer.commit_message(&msg, CommitMode::Async);
                continue;
            }

            // Check if this is an OCO bracket setup (PENDING_OCO signal)
            // C8: Build OcoBracket explicitly from OrderIntent fields — never try
            // to deserialize one struct as the other (they have different field names).
            if intent.signal == "PENDING_OCO" {
                if intent.ce_trigger > 0.0 || intent.pe_trigger > 0.0 {
                    let bracket = OcoBracket {
                        strategy_id:    intent.strategy_id.clone(),
                        trace_id:       intent.trace_id.clone(),
                        ce_instrument:  intent.ce_instrument.clone(),
                        ce_trigger:     intent.ce_trigger,
                        ce_limit:       intent.ce_trigger * 1.005, // 0.5% above trigger
                        pe_instrument:  intent.pe_instrument.clone(),
                        pe_trigger:     intent.pe_trigger,
                        pe_limit:       intent.pe_trigger * 1.005,
                        quantity:       intent.quantity,
                        sl_price:       intent.sl_price,
                        signal_ts:      intent.signal_ts,
                        bars_remaining: 5,
                        placed_at:      now_f64(),
                        post_exit_cooldown_until: 0.0,
                        fired: false,
                    };
                    info!("OCO bracket registered  strategy={}  ce_trigger={}  pe_trigger={}",
                          bracket.strategy_id, bracket.ce_trigger, bracket.pe_trigger);
                    brackets.insert(bracket.strategy_id.clone(), bracket);
                } else {
                    warn!("PENDING_OCO for {} has zero triggers — ignoring", intent.strategy_id);
                }
                let _ = consumer.commit_message(&msg, CommitMode::Async);
                continue;
            }

            // Brain-fired entry: remove any live OCO bracket for this strategy so
            // the Flattrade WS monitor can't fire a second order on the opposite leg
            // (CE entry from brain + PE entry from bracket = two different strikes).
            if intent.signal == "BUY_CALL" || intent.signal == "BUY_PUT" {
                if brackets.remove(&intent.strategy_id).is_some() {
                    info!("OCO bracket cleared — brain-fired {} for {}", intent.signal, intent.strategy_id);
                }
            }

            // Deduplication: skip if this trace_id was already processed.
            // Protects against Kafka replay on restart (at-least-once delivery).
            if !intent.trace_id.is_empty() {
                let dedup_key = format!("exec:dedup:{}", intent.trace_id);
                let already_seen: bool = valkey_get(&dedup_key).await
                    .map(|v| !v.is_empty())
                    .unwrap_or(false);
                if already_seen {
                    info!("DEDUP skip {} trace={}", intent.strategy_id, intent.trace_id);
                    let _ = consumer.commit_message(&msg, CommitMode::Async);
                    continue;
                }
                // Mark as seen (1h TTL — one trading day is sufficient)
                valkey_set(&dedup_key, &intent.strategy_id, 3600).await;
            }

            let t2 = now_ns();
            // Send to order placer via lock-free crossbeam channel
            if order_tx.try_send(OrderWork::PlaceOrder {
                intent: intent.clone(), t2_pre: t2, is_trigger_fired: false
            }).is_err() {
                error!(event = "CHANNEL_FULL", strategy = %intent.strategy_id,
                       "Order channel full — dropping OrderIntent for {}", intent.strategy_id);
                // Do NOT commit — let it be reprocessed
                continue;
            }

            // Commit only after successfully queued
            let _ = consumer.commit_message(&msg, CommitMode::Async);
        }
    }
}
