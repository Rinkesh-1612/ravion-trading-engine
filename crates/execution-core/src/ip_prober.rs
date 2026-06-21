/// Flattrade cluster IP prober.
///
/// Flattrade has 3 cluster IPs. Rather than round-robin on failure,
/// we pre-probe all 3 at startup and periodically, selecting the fastest.
///
/// Pattern: Used by Jane Street and Optiver for multi-path broker connections.
/// Even a 50ms difference in broker RTT compounds across multiple trades.

use reqwest::Client;
use std::time::{Duration, Instant};
use tracing::{debug, info};

const CLUSTER_IPS: &[&str] = &[
    "180.179.44.228",
    "180.179.44.226",
    "180.179.44.229",
];
const PROBE_ENDPOINT: &str = "/PiConnectAPI/OrderBook";
const PROBE_TIMEOUT_MS: u64 = 2000;

/// Probe all cluster IPs and return them sorted by response time (fastest first).
pub async fn probe_and_rank(jkey: &str, user_id: &str) -> Vec<(&'static str, u64)> {
    let client = Client::builder()
        .timeout(Duration::from_millis(PROBE_TIMEOUT_MS))
        .danger_accept_invalid_certs(true)
        .local_address("0.0.0.0".parse().ok())
        .build()
        .unwrap_or_default();

    let payload = format!(r#"jData={{"uid":"{}"}}&jKey={}"#, user_id, jkey);

    let mut results: Vec<(&'static str, u64)> = vec![];

    for &ip in CLUSTER_IPS {
        let url = format!("https://{ip}{PROBE_ENDPOINT}");
        let t0  = Instant::now();
        match client
            .post(&url)
            .header("Content-Type", "application/json")
            .body(payload.clone())
            .send()
            .await
        {
            Ok(r) if r.status().is_success() || r.status().as_u16() < 500 => {
                let ms = t0.elapsed().as_millis() as u64;
                debug!("IP {} responded in {}ms", ip, ms);
                results.push((ip, ms));
            }
            Ok(r) => {
                debug!("IP {} returned status {}", ip, r.status());
                results.push((ip, PROBE_TIMEOUT_MS)); // penalise
            }
            Err(e) => {
                debug!("IP {} unreachable: {}", ip, e);
                results.push((ip, PROBE_TIMEOUT_MS * 2)); // heaviest penalty
            }
        }
    }

    results.sort_by_key(|&(_, ms)| ms);
    info!("IP ranking: {:?}", results);
    results
}

/// Build a Flattrade API URL using the fastest available IP.
pub fn fastest_url(ranked: &[(&'static str, u64)], endpoint: &str) -> String {
    let ip = ranked.first().map(|&(ip, _)| ip).unwrap_or(CLUSTER_IPS[0]);
    format!("https://{ip}/PiConnectAPI/{endpoint}")
}
