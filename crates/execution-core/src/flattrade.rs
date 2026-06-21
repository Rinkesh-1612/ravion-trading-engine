/// Flattrade PiConnect REST client.
/// Exact port of Python flattrade_client.py with Rust idioms.
///
/// Key quirks (all preserved from V1):
///   - Body format: `jData={json_str}&jKey={jkey}` (NOT standard JSON body)
///   - Content-Type header must be `application/json` (Flattrade docs)
///   - IP failover across 3 cluster nodes on 502/503/504
///   - NFO MARKET orders converted to Marketed Limit (Flattrade rejects pure MARKET on NFO)
///   - Force IPv4 to avoid "INVALID_IP" if VPS has IPv6 enabled
use reqwest::{Client, header};
use serde_json::{json, Value};
use sha2::{Sha256, Digest};
use tracing::{error, info, warn};

// ── Pure pricing helpers (tested inline, no network needed) ───────────────────

/// Round to nearest ₹0.05 tick (NFO option minimum price movement).
pub fn round_to_tick(price: f64) -> f64 {
    (price / 0.05).round() * 0.05
}

/// Compute marketed-limit price and order type for an NFO order.
/// Buy:  hint × 1.05, rounded to 0.05  →  LMT
/// Sell: hint × 0.95, rounded to 0.05  →  LMT
/// Other exchanges or zero hint         →  MKT at 0.0
pub fn marketed_limit(exchange: &str, side: &str, hint: f64) -> (f64, &'static str) {
    if exchange == "NFO" && side == "B" && hint > 0.0 {
        (round_to_tick(hint * 1.05), "LMT")
    } else if exchange == "NFO" && side == "S" && hint > 0.0 {
        (round_to_tick(hint * 0.95), "LMT")
    } else {
        (0.0, "MKT")
    }
}

const CLUSTER_IPS: &[&str] = &["180.179.44.228", "180.179.44.226", "180.179.44.229"];
const AUTH_URL:    &str    = "https://authapi.flattrade.in/trade/apitoken";

pub struct FlattradeClient {
    client:     Client,
    api_key:    String,
    api_secret: String,
    pub user_id:    String,
    pub account_id: String,
    pub jkey:       Option<String>,
    ip_idx:     usize,
}

impl FlattradeClient {
    pub fn new(api_key: String, api_secret: String, user_id: String, account_id: String) -> Self {
        // Force IPv4 — reqwest uses system resolver; Flattrade whitelist is IPv4-only
        let client = Client::builder()
            .danger_accept_invalid_certs(true)
            .local_address("0.0.0.0".parse().ok())
            .timeout(std::time::Duration::from_secs(5))
            .build()
            .unwrap_or_default();
        Self { client, api_key, api_secret, user_id, account_id, jkey: None, ip_idx: 0 }
    }

    pub fn set_jkey(&mut self, jkey: String) {
        info!("jKey set (len={})", jkey.len());
        self.jkey = Some(jkey);
    }

    fn auth_hash(&self, request_code: &str) -> String {
        let raw = format!("{}{}{}", self.api_key, request_code, self.api_secret);
        let mut hasher = Sha256::new();
        hasher.update(raw.as_bytes());
        format!("{:x}", hasher.finalize())
    }

    async fn post(&mut self, endpoint: &str, jdata: &Value) -> Option<Value> {
        let jkey = self.jkey.as_ref()?;
        let payload = format!("jData={}&jKey={}", serde_json::to_string(jdata).ok()?, jkey);

        let mut headers = header::HeaderMap::new();
        headers.insert(header::CONTENT_TYPE, "application/json".parse().unwrap());
        headers.insert(header::USER_AGENT, "Mozilla/5.0 RavionV2/1.0".parse().unwrap());

        for attempt in 0..5usize {
            let ip  = CLUSTER_IPS[self.ip_idx];
            let url = format!("https://{ip}/PiConnectAPI/{endpoint}");

            match self.client.post(&url)
                .headers(headers.clone())
                .body(payload.clone())
                .send()
                .await
            {
                Ok(r) if r.status().is_server_error() => {
                    warn!("Gateway error {} on {ip} (attempt {attempt})  — failing over", r.status());
                    self.ip_idx = (self.ip_idx + 1) % CLUSTER_IPS.len();
                }
                Ok(r) => return r.json::<Value>().await.ok(),
                Err(e) if attempt < 4 => {
                    warn!("Request error: {e} — retrying");
                    self.ip_idx = (self.ip_idx + 1) % CLUSTER_IPS.len();
                }
                Err(e) => { error!("All retries exhausted: {e}"); return None; }
            }
        }
        None
    }

    pub async fn place_order(
        &mut self,
        exchange:          &str,
        trading_symbol:    &str,
        quantity:          u32,
        transaction_type:  &str,  // "B" | "S"
        mut price:         f64,
        mut price_type:    &str,  // "MKT" | "LMT"
        product:           &str,  // "I" (MIS) | "M" (NRML)
        remarks:           &str,
    ) -> Option<Value> {
        // NFO MARKET → Marketed Limit
        let mut effective_price_type = price_type.to_string();
        if exchange == "NFO" && price_type == "MKT" {
            effective_price_type = "LMT".to_string();
            price = if price > 0.0 {
                let raw = if transaction_type == "B" { price * 1.05 } else { price * 0.95 };
                (raw / 0.05).round() * 0.05
            } else {
                if transaction_type == "B" { 99999.0 } else { 0.05 }
            };
        }

        let jdata = json!({
            "uid":      self.user_id,
            "actid":    self.account_id,
            "exch":     exchange,
            "tsym":     trading_symbol,
            "qty":      quantity.to_string(),
            "prc":      format!("{price:.2}"),
            "prctyp":   effective_price_type,
            "trantype": transaction_type,
            "prd":      product,
            "ret":      "DAY",
            "remarks":  remarks,
        });
        self.post("PlaceOrder", &jdata).await
    }

    /// Place order using a pre-computed URL (from IP prober).
    /// Skips the URL construction in `post()` — direct to fastest IP.
    pub async fn place_order_url(
        &mut self,
        url:              &str,
        exchange:         &str,
        trading_symbol:   &str,
        quantity:         u32,
        transaction_type: &str,
        price:            f64,
        price_type:       &str,
        product:          &str,
        remarks:          &str,
    ) -> Option<Value> {
        let jkey = self.jkey.as_ref()?;
        let payload = format!(
            "jData={}&jKey={}",
            serde_json::to_string(&json!({
                "uid": self.user_id, "actid": self.account_id,
                "exch": exchange, "tsym": trading_symbol,
                "qty": quantity.to_string(),
                "prc": format!("{price:.2}"),
                "prctyp": price_type,
                "trantype": transaction_type,
                "prd": product, "ret": "DAY",
                "remarks": remarks,
            })).ok()?,
            jkey
        );
        match self.client.post(url)
            .header("Content-Type", "application/json")
            .header("User-Agent", "Mozilla/5.0 RavionV2/1.0")
            .body(payload)
            .send()
            .await
        {
            Ok(r) => r.json::<Value>().await.ok(),
            Err(e) => { tracing::error!("place_order_url: {e}"); None }
        }
    }

    /// Modify a working order. PiConnect endpoint: `ModifyOrder`.
    /// All fields below match V1 `flattrade_oems_client.modify_order`.
    /// Returns the broker response JSON or None on transport failure.
    pub async fn modify_order(
        &mut self,
        order_id:       &str,
        exchange:       &str,
        trading_symbol: &str,
        quantity:       u32,
        price:          f64,
        price_type:     &str,   // "LMT" | "MKT" | "SL-LMT" | "SL-MKT"
    ) -> Option<Value> {
        let jdata = json!({
            "uid":        self.user_id,
            "actid":      self.account_id,
            "norenordno": order_id,
            "exch":       exchange,
            "tsym":       trading_symbol,
            "qty":        quantity.to_string(),
            "prc":        format!("{price:.2}"),
            "prctyp":     price_type,
            "ret":        "DAY",
        });
        self.post("ModifyOrder", &jdata).await
    }

    /// Fetch broker's current position book. Used by the 15s reconcile loop.
    pub async fn get_position_book(&mut self) -> Vec<Value> {
        self.post("PositionBook", &json!({"uid": self.user_id, "actid": self.account_id}))
            .await
            .and_then(|v| if v.is_array() { Some(v) } else { None })
            .map(|v| v.as_array().cloned().unwrap_or_default())
            .unwrap_or_default()
    }

    /// Cancel a single order by its broker order ID.
    /// Used by integration tests to clean up test orders immediately.
    pub async fn cancel_order_by_id(&mut self, order_id: &str, exchange: &str) -> Option<Value> {
        self.post("CancelOrder", &json!({
            "uid":        self.user_id,
            "norenordno": order_id,
            "exch":       exchange,
        })).await
    }

    pub async fn cancel_all_orders(&mut self) -> Vec<Value> {
        let orders = self.post("OrderBook", &json!({"uid": self.user_id}))
            .await
            .and_then(|v| if v.is_array() { Some(v) } else { None })
            .unwrap_or_else(|| json!([]));

        let mut results = vec![];
        let empty = vec![];
        for order in orders.as_array().unwrap_or(&empty) {
            let status = order["status"].as_str().unwrap_or("");
            if matches!(status, "OPEN" | "PENDING" | "TRIGGER_PENDING") {
                if let Some(oid) = order["norenordno"].as_str() {
                    let exch = order["exch"].as_str().unwrap_or("NFO");
                    if let Some(r) = self.post("CancelOrder", &json!({"uid":self.user_id,"norenordno":oid,"exch":exch})).await {
                        results.push(r);
                    }
                }
            }
        }
        results
    }

    /// Fetch account limits — returns the Flattrade Limits response.
    /// The `cash` field (string) holds free available margin.
    pub async fn get_limits(&mut self) -> Option<Value> {
        self.post("Limits", &json!({
            "uid":   self.user_id,
            "actid": self.account_id,
        })).await
    }

    pub async fn flatten_all_positions(&mut self) -> Vec<Value> {
        let positions = self.post("PositionBook", &json!({"uid":self.user_id,"actid":self.account_id}))
            .await
            .and_then(|v| if v.is_array() { Some(v) } else { None })
            .unwrap_or_else(|| json!([]));

        let mut results = vec![];
        let empty2 = vec![];
        for pos in positions.as_array().unwrap_or(&empty2) {
            let qty: i64 = pos["netqty"].as_str().and_then(|s| s.parse().ok()).unwrap_or(0);
            if qty == 0 { continue; }
            let side = if qty > 0 { "S" } else { "B" };
            let exch = pos["exch"].as_str().unwrap_or("NFO");
            let price = if side == "S" { 0.05_f64 } else { 99999.0_f64 };
            let jdata = json!({
                "uid": self.user_id, "actid": self.account_id,
                "exch": exch, "tsym": pos["tsym"],
                "qty": qty.unsigned_abs().to_string(),
                "prc": format!("{price:.2}"), "prctyp": "LMT",
                "trantype": side, "prd": pos["prd"], "ret": "DAY",
                "remarks": "FLATTEN_PANIC",
            });
            if let Some(r) = self.post("PlaceOrder", &jdata).await {
                results.push(r);
            }
        }
        results
    }
}

// ─────────────────────────────────────────────────────────────────────────────
#[cfg(test)]
mod tests {
    use super::*;

    // ── round_to_tick ─────────────────────────────────────────────────────

    #[test]
    fn tick_rounding_exact() {
        assert!((round_to_tick(100.0) - 100.0).abs() < 1e-9);
        assert!((round_to_tick(99.75) - 99.75).abs() < 1e-9);
        assert!((round_to_tick(0.05)  - 0.05 ).abs() < 1e-9);
    }

    #[test]
    fn tick_rounding_snaps_to_grid() {
        // 0.07 → nearest 0.05 = 0.05
        assert!((round_to_tick(0.07) - 0.05).abs() < 1e-9);
        // 0.08 → nearest 0.05 = 0.10
        assert!((round_to_tick(0.08) - 0.10).abs() < 1e-9);
    }

    #[test]
    fn all_outputs_on_tick_grid() {
        for &p in &[0.5, 1.0, 7.7, 15.3, 99.9, 250.0, 501.1, 9999.99_f64] {
            let (buy, _)  = marketed_limit("NFO", "B", p);
            let (sell, _) = marketed_limit("NFO", "S", p);
            let buy_c  = (buy  * 100.0).round() as i64;
            let sell_c = (sell * 100.0).round() as i64;
            assert_eq!(buy_c  % 5, 0, "buy  {buy:.2} off-grid for hint={p}");
            assert_eq!(sell_c % 5, 0, "sell {sell:.2} off-grid for hint={p}");
        }
    }

    // ── marketed_limit ────────────────────────────────────────────────────

    #[test]
    fn nfo_buy_5pct_premium() {
        let (p, t) = marketed_limit("NFO", "B", 100.0);
        assert_eq!(t, "LMT");
        assert!((p - 105.0).abs() < 0.001, "got {p}");
    }

    #[test]
    fn nfo_sell_5pct_discount() {
        let (p, t) = marketed_limit("NFO", "S", 100.0);
        assert_eq!(t, "LMT");
        assert!((p - 95.0).abs() < 0.001, "got {p}");
    }

    #[test]
    fn buy_limit_above_hint() {
        for hint in [1.0, 10.0, 100.0, 500.0, 2000.0_f64] {
            let (p, t) = marketed_limit("NFO", "B", hint);
            if t == "LMT" { assert!(p > hint, "buy {p} <= hint {hint}"); }
        }
    }

    #[test]
    fn sell_limit_below_hint() {
        for hint in [1.0, 10.0, 100.0, 500.0, 2000.0_f64] {
            let (p, t) = marketed_limit("NFO", "S", hint);
            if t == "LMT" { assert!(p < hint, "sell {p} >= hint {hint}"); }
        }
    }

    #[test]
    fn zero_hint_gives_mkt() {
        let (_, t) = marketed_limit("NFO", "B", 0.0);
        assert_eq!(t, "MKT");
    }

    #[test]
    fn non_nfo_gives_mkt() {
        let (_, t) = marketed_limit("NSE", "B", 500.0);
        assert_eq!(t, "MKT");
        let (_, t2) = marketed_limit("BSE", "S", 100.0);
        assert_eq!(t2, "MKT");
    }

    #[test]
    fn large_option_price_on_grid() {
        // BankNifty ITM: 3000 × 1.05 = 3150 (already on grid)
        let (p, t) = marketed_limit("NFO", "B", 3000.0);
        assert_eq!(t, "LMT");
        assert!((p - 3150.0).abs() < 0.001, "got {p}");
    }
}
