/// ClickHouse batch writer — inserts bars via HTTP JSONEachRow.
use crate::bar::Bar;
use reqwest::Client;
use tracing::error;

pub struct ChWriter {
    client:  Client,
    url:     String,
    buf:     Vec<Bar>,
    batch:   usize,
}

impl ChWriter {
    pub fn new(host: &str, port: &str, db: &str, user: &str, password: &str) -> Self {
        // input_format_skip_unknown_fields=1 lets the Bar struct grow new fields
        // without breaking inserts when the CH DDL hasn't been migrated yet.
        let url = format!(
            "http://{host}:{port}/?database={db}&user={user}&password={password}\
             &input_format_skip_unknown_fields=1\
             &input_format_null_as_default=1\
             &query=INSERT+INTO+bars+FORMAT+JSONEachRow"
        );
        Self { client: Client::new(), url, buf: Vec::new(), batch: 200 }
    }

    pub fn write(&mut self, bar: Bar) {
        self.buf.push(bar);
        if self.buf.len() >= self.batch {
            // fire-and-forget flush — caller must tokio::spawn this
        }
    }

    /// Flush buffered rows. Call from async context.
    pub async fn flush(&mut self) {
        if self.buf.is_empty() { return; }
        let rows = std::mem::take(&mut self.buf);
        // ClickHouse bars table uses column `ts` (DateTime64 ms) but Bar struct has `timestamp` (f64 secs).
        // Inject `ts` as epoch milliseconds and remove `timestamp` to avoid unknown-field errors.
        let payload = rows.iter()
            .filter_map(|r| {
                let mut v: serde_json::Value = serde_json::to_value(r).ok()?;
                let ts_ms = v.get("timestamp")
                    .and_then(|t| t.as_f64())
                    .map(|f| (f * 1000.0) as i64)
                    .unwrap_or(0);
                if let Some(obj) = v.as_object_mut() {
                    obj.remove("timestamp");
                    obj.insert("ts".into(), serde_json::Value::Number(ts_ms.into()));
                }
                serde_json::to_string(&v).ok()
            })
            .collect::<Vec<_>>()
            .join("\n");

        if let Err(e) = self.client
            .post(&self.url)
            .header("Content-Type", "application/json")
            .body(payload)
            .send()
            .await
        {
            error!("ClickHouse flush failed ({} rows): {}", rows.len(), e);
        }
    }
}
