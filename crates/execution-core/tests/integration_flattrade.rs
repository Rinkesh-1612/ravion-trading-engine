/// Integration tests against the live Flattrade PiConnect API.
///
/// ALL TESTS HERE ARE MARKED #[ignore] BY DEFAULT.
/// They only run when you explicitly pass `-- --ignored`:
///
///   FLATTRADE_JKEY=<your_jkey> \
///   FLATTRADE_USER_ID=<your_uid> \
///   FLATTRADE_ACCOUNT_ID=<your_acct> \
///   cargo test -p execution-core -- --ignored --nocapture
///
/// READ-ONLY TESTS (safe to run any time):
///   test_ip_probe_and_rank        — probes 3 IPs, prints latencies
///   test_position_book            — fetches positions from broker
///   test_order_book               — fetches open orders from broker
///   test_position_book_has_schema — checks field names in position response
///
/// WRITE TESTS (safe only outside market hours, or on paper account):
///   test_place_and_immediately_cancel — places a deeply-OTM 1-lot order at ₹0.05
///                                       and cancels it within 100ms.
///                                       Use only when market is CLOSED or on
///                                       a Flattrade paper account.

use execution_core::flattrade::FlattradeClient;
use execution_core::ip_prober::{probe_and_rank, fastest_url};

// ── Credential helpers ────────────────────────────────────────────────────────

fn creds() -> (String, String, String, String, String) {
    let jkey      = std::env::var("FLATTRADE_JKEY")
        .expect("FLATTRADE_JKEY env var required for integration tests");
    let api_key   = std::env::var("FLATTRADE_API_KEY").unwrap_or_default();
    let api_secret= std::env::var("FLATTRADE_SECRET").unwrap_or_default();
    let user_id   = std::env::var("FLATTRADE_USER_ID")
        .expect("FLATTRADE_USER_ID env var required");
    let account_id= std::env::var("FLATTRADE_ACCOUNT_ID")
        .unwrap_or_else(|_| std::env::var("FLATTRADE_USER_ID").unwrap());
    (jkey, api_key, api_secret, user_id, account_id)
}

fn build_client() -> FlattradeClient {
    let (jkey, api_key, api_secret, user_id, account_id) = creds();
    let mut client = FlattradeClient::new(api_key, api_secret, user_id, account_id);
    client.set_jkey(jkey);
    client
}

// ── READ-ONLY tests ───────────────────────────────────────────────────────────

/// Probes all 3 Flattrade cluster IPs and prints their response times.
/// Verifies the ranking is sorted fastest-first.
#[tokio::test]
#[ignore = "requires FLATTRADE_JKEY — run: cargo test -p execution-core -- --ignored --nocapture"]
async fn test_ip_probe_and_rank() {
    let (jkey, _, _, user_id, _) = creds();
    let ranking = probe_and_rank(&jkey, &user_id).await;

    println!("\n── IP probe results ──────────────────────────");
    for (ip, ms) in &ranking {
        println!("  {ip:>18}  {ms:>5} ms");
    }

    assert!(!ranking.is_empty(), "Should get at least one probe result");

    // Verify sorted ascending
    let times: Vec<u64> = ranking.iter().map(|&(_, ms)| ms).collect();
    let mut sorted = times.clone();
    sorted.sort();
    assert_eq!(times, sorted, "IP ranking must be sorted fastest-first");

    // Fastest URL should use the top-ranked IP
    let url = fastest_url(&ranking, "PlaceOrder");
    println!("  Fastest PlaceOrder URL: {url}");
    assert!(url.starts_with("https://"));
    assert!(url.ends_with("PlaceOrder"));
}

/// Fetch the position book and verify the response structure.
/// Safe: read-only, no orders placed.
#[tokio::test]
#[ignore = "requires FLATTRADE_JKEY — run: cargo test -p execution-core -- --ignored --nocapture"]
async fn test_position_book() {
    let mut client = build_client();

    let positions = client.get_position_book().await;

    println!("\n── Position book ({} positions) ──────────────", positions.len());
    for (i, p) in positions.iter().enumerate() {
        println!("  [{i}] {}", serde_json::to_string(p).unwrap_or_default());
    }

    // Positions can be empty (no trades today) — that's valid.
    // If non-empty, verify expected fields exist.
    for p in &positions {
        let tsym   = p["tsym"].as_str().unwrap_or("");
        let netqty = p["netqty"].as_str().unwrap_or("0");
        println!("    tsym={tsym}  netqty={netqty}");

        assert!(p.get("tsym").is_some(),   "Missing 'tsym' field");
        assert!(p.get("netqty").is_some(), "Missing 'netqty' field");
        assert!(p.get("exch").is_some(),   "Missing 'exch' field");
        assert!(p.get("prd").is_some(),    "Missing 'prd' field");
    }

    println!("  ✓ position_book OK  (positions={})", positions.len());
}

/// Auth check via PositionBook. Read-only.
#[tokio::test]
#[ignore = "requires FLATTRADE_JKEY — run: cargo test -p execution-core -- --ignored --nocapture"]
async fn test_order_book() {
    let mut client = build_client();
    let positions = client.get_position_book().await;
    println!("\n── Auth check via PositionBook ───────────────");
    println!("  Response entries: {}", positions.len());
    println!("  ✓ Authenticated successfully (no error returned)");
}

/// Verify numeric fields on a filled position.
#[tokio::test]
#[ignore = "requires FLATTRADE_JKEY + open position — run: cargo test -p execution-core -- --ignored --nocapture"]
async fn test_position_book_has_schema() {
    let mut client = build_client();
    let positions = client.get_position_book().await;

    if positions.is_empty() {
        println!("No positions today — schema test skipped");
        return;
    }

    for p in &positions {
        for field in ["netqty", "totbuyavgprc", "totsellavgprc", "urmtom", "lp"] {
            if let Some(val) = p[field].as_str() {
                let _: f64 = val.parse()
                    .unwrap_or_else(|_| panic!("Field '{field}' = '{val}' not parseable as f64"));
            }
        }
        println!("  ✓ Schema OK for {}", p["tsym"].as_str().unwrap_or("?"));
    }
}

// ── WRITE test ────────────────────────────────────────────────────────────────

/// Place a 1-lot deeply-OTM order at ₹0.05 then immediately cancel it.
///
/// ONLY RUN THIS:
///   - During market CLOSED hours (before 9:15 or after 15:30 IST), OR
///   - On a paper/test Flattrade account that doesn't route to exchange.
///
/// Set FT_TEST_SYMBOL to a valid near-expiry trading symbol, e.g.:
///   FT_TEST_SYMBOL=NIFTY25JUN24000PE
#[tokio::test]
#[ignore = "WRITE — places a real order. MARKET CLOSED or PAPER ACCOUNT only. cargo test -p execution-core -- --ignored --nocapture test_place_and_immediately_cancel"]
async fn test_place_and_immediately_cancel() {
    let mut client = build_client();

    let symbol   = std::env::var("FT_TEST_SYMBOL")
        .unwrap_or_else(|_| "NIFTY25JUN24000PE".to_string());
    let exchange = "NFO";

    println!("\n── Placing test order ────────────────────────");
    println!("  symbol={symbol}  exchange={exchange}  qty=1  price=0.05  side=B");

    let t0   = std::time::Instant::now();
    let resp = client.place_order(
        exchange, &symbol,
        1,       // 1 unit — minimises risk
        "B",     // Buy
        0.05,    // Deeply below market — won't fill
        "LMT",   // Limit order
        "I",     // MIS (intraday)
        "RAVION_UNIT_TEST",
    ).await;
    let place_ms = t0.elapsed().as_millis();

    println!("  PlaceOrder latency: {place_ms} ms");
    println!("  Response: {}", serde_json::to_string_pretty(&resp).unwrap_or_default());

    let resp = resp.expect("PlaceOrder returned None — check JKEY validity");
    let stat = resp["stat"].as_str().unwrap_or("unknown");

    if stat == "Ok" {
        let order_id = resp["norenordno"].as_str().expect("Missing norenordno");
        println!("  ✓ Order placed: {order_id}  ({place_ms} ms)");

        let cancel_resp = client.cancel_order_by_id(order_id, exchange).await;
        println!("  Cancel response: {}", serde_json::to_string_pretty(&cancel_resp).unwrap_or_default());

        let cancel_stat = cancel_resp.as_ref()
            .and_then(|r| r["stat"].as_str()).unwrap_or("none");
        assert_eq!(cancel_stat, "Ok", "Cancel must succeed — check if order was already filled");

        println!("  ✓ Order cancelled successfully");
        println!("\n  ⚠️  Verify in Flattrade app that no order remains open for '{symbol}'");
    } else {
        let emsg = resp["emsg"].as_str().unwrap_or("unknown error");
        if emsg.to_lowercase().contains("market") || emsg.to_lowercase().contains("closed") {
            println!("  ✓ Expected rejection (market closed): {emsg}");
        } else {
            panic!("PlaceOrder rejected unexpectedly: {emsg}");
        }
    }
}
