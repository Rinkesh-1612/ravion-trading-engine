/// Warm-start protocol for indicator-engine.
///
/// On startup, queries ClickHouse for the last WARMUP_BARS bars per symbol.
/// Replays them through each symbol's indicator state so that EMAs, ATR,
/// SmartLookback etc are fully converged before the first live tick arrives.
///
/// This eliminates the "30-minute garbage window" after every restart.
///
/// Pattern: Apache Flink's "state recovery from external store".
/// ClickHouse is our checkpoint store (it already has the bar history).

use crate::symbol_state::SymbolState;
use reqwest::Client;
use std::collections::HashMap;
use std::env;
use std::time::{SystemTime, UNIX_EPOCH};
use tracing::{info, warn};

// 120 was enough for ATR/angle convergence but missed the full session for the
// price-bin sieve (which needs every bar since 9:15 to compute correct S/R force).
// A NIFTY session runs ~270 bars; 400 captures the full day + ~130 prior-session
// bars for cross-session indicator seeding. Warmup is all in-memory after the
// ClickHouse fetch, so processing 400 instead of 120 rows adds <50ms.
const WARMUP_BARS: usize = 400;

/// NSE session start: 09:15 IST = 03:45 UTC = 13500 seconds after midnight UTC.
fn today_session_start_utc() -> i64 {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH).unwrap_or_default().as_secs() as i64;
    let today_midnight = now - (now % 86400);
    today_midnight + 3 * 3600 + 45 * 60  // 03:45:00 UTC
}

pub async fn warm_all_symbols(
    states: &mut HashMap<String, SymbolState>,
    vkconn: Option<&mut redis::aio::ConnectionManager>,
) {
    let host = env::var("CLICKHOUSE_HOST").unwrap_or_else(|_| "clickhouse".into());
    let port = env::var("CLICKHOUSE_PORT").unwrap_or_else(|_| "8123".into());
    let db   = env::var("CLICKHOUSE_DB").unwrap_or_else(|_| "ravion".into());
    let user = env::var("CLICKHOUSE_USER").unwrap_or_else(|_| "ravion".into());
    let pass = env::var("CLICKHOUSE_PASSWORD").unwrap_or_default();

    let sql = format!(
        "SELECT symbol, toUnixTimestamp(ts) AS bar_ts, high, low, close, volume, net_delta, whale_net_delta, bar_retail_delta \
         FROM {db}.bars \
         WHERE ts >= now() - INTERVAL 24 HOUR \
         ORDER BY symbol, ts DESC \
         LIMIT {WARMUP_BARS} BY symbol"
    );

    let url = format!(
        "http://{host}:{port}/?database={db}&user={user}&password={pass}\
         &default_format=JSONEachRow&query={}",
         urlencoding::encode(&sql)
    );

    let client = Client::new();
    let resp = match client.get(&url)
        .timeout(std::time::Duration::from_secs(15))
        .send().await
    {
        Ok(r)  => r,
        Err(e) => { warn!("Warmup query failed: {} — starting cold", e); return; }
    };

    let body = match resp.text().await {
        Ok(b)  => b,
        Err(e) => { warn!("Warmup body read: {} — starting cold", e); return; }
    };

    let mut by_symbol: HashMap<String, Vec<serde_json::Value>> = HashMap::new();
    for line in body.lines() {
        if let Ok(v) = serde_json::from_str::<serde_json::Value>(line) {
            if let Some(sym) = v["symbol"].as_str() {
                by_symbol.entry(sym.to_string()).or_default().push(v);
            }
        }
    }

    // Reverse the vector of bars for each symbol so they are processed oldest-to-newest (chronological order)
    for bars in by_symbol.values_mut() {
        bars.reverse();
    }

    if by_symbol.is_empty() {
        info!("Warmup: no historical bars — starting cold (expected on first run)");
        return;
    }

    info!("Warming {} symbols from ClickHouse", by_symbol.len());

    // Wrap vkconn in an Option of connection manager to handle mutable reference sharing
    let mut vkconn_opt = vkconn;

    // Delete the sieve history on startup so we don't mix old data with new data
    if let Some(vk) = vkconn_opt.as_mut() {
        let _: redis::RedisResult<()> = redis::cmd("DEL")
            .arg("options:NIFTY:sieve:hist")
            .query_async(*vk).await;
    }

    let session_start = today_session_start_utc();

    for (symbol, bars) in &by_symbol {
        let state = states
            .entry(symbol.clone())
            .or_insert_with(|| SymbolState::new(symbol.clone()));

        let n = bars.len();
        let mut prior = 0usize;
        let mut session = 0usize;
        let is_nifty_fut = symbol.contains("NIFTY") && symbol.contains("FUT");

        for b in bars {
            let bar_ts = b["bar_ts"].as_i64().unwrap_or(0);
            let high   = b["high"].as_f64().unwrap_or(0.0);
            let low    = b["low"].as_f64().unwrap_or(0.0);
            let close  = b["close"].as_f64().unwrap_or(0.0);
            let volume = b["volume"].as_f64().unwrap_or(0.0);
            let delta  = b["net_delta"].as_f64().unwrap_or(0.0);
            let whale_net  = b["whale_net_delta"].as_f64().unwrap_or(0.0);
            let retail_net = b["bar_retail_delta"].as_f64().unwrap_or(0.0);

            let corrupted = (delta == 0.0 && volume > 1000.0) || delta.abs() > 50_000.0;
            if corrupted {
                continue;
            }

            if bar_ts >= session_start {
                state.force_session_bar(high, low, close, volume, delta, whale_net, retail_net);
                session += 1;

                // For NIFTY FUT, if it is from today's session, push the sieve state to Valkey
                if is_nifty_fut {
                    if let Some(vk) = vkconn_opt.as_mut() {
                        let f = state.sieve_forces();
                        let snap = state.sieve_snapshot().unwrap_or_default();
                        let bins: Vec<serde_json::Value> = snap.into_iter().map(|(lvl, force)| {
                            serde_json::json!({
                                "level": lvl,
                                "force": force,
                            })
                        }).collect();

                        let payload = serde_json::json!({
                            "ts":         bar_ts,
                            "ltp":        close,
                            "support":    f.support,
                            "resistance": f.resistance,
                            "bins":       bins,
                        }).to_string();

                        let _: redis::RedisResult<()> = redis::cmd("LPUSH")
                            .arg("options:NIFTY:sieve:hist").arg(&payload)
                            .query_async(*vk).await;
                        let _: redis::RedisResult<()> = redis::cmd("LTRIM")
                            .arg("options:NIFTY:sieve:hist").arg(0).arg(599)
                            .query_async(*vk).await;
                        let _: redis::RedisResult<()> = redis::cmd("EXPIRE")
                            .arg("options:NIFTY:sieve:hist").arg(86400)
                            .query_async(*vk).await;
                    }
                }
            } else {
                state.force_bar_update(high, low, close, volume, delta, whale_net, retail_net);
                prior += 1;
            }
        }

        info!("  {:<30} {} bars ({} prior + {} session)  angle={:.4}  vector={}",
              symbol, n, prior, session, state.current_angle(), state.current_vector());
    }
}
