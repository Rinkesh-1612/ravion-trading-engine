//! ravion-log — one-line structured logging init for every Rust service.
//!
//! `ravion_log::init("execution-gateway")` keeps the normal stdout logs AND
//! ships every `tracing` event to the `system.logs` Redpanda topic in the exact
//! JSON shape the Python `RavionHandler` + `log-server` already expect:
//!
//! ```json
//! { "ts","ts_epoch","level","service","strategy_id","trace_id","message","context" }
//! ```
//!
//! So existing `info!/warn!/error!` calls auto-ship — no call-site changes. To
//! attach structured fields (the Phase-2 event taxonomy), just add them:
//!
//! ```ignore
//! info!(event = "FILL", order_id = %oid, slippage = slip, "fill confirmed");
//! ```
//! `event`, `order_id`, `slippage` land in `context`; `message` is the text.
//! `strategy_id` and `trace_id`, if present as fields, are lifted to top level.

use std::time::{SystemTime, UNIX_EPOCH};

use chrono::{FixedOffset, TimeZone, Utc};
use rdkafka::config::ClientConfig;
use rdkafka::producer::{BaseRecord, ThreadedProducer};
use serde_json::{Map, Value};
use tracing::field::{Field, Visit};
use tracing::{Event, Subscriber};
use tracing_subscriber::layer::{Context, Layer};
use tracing_subscriber::prelude::*;
use tracing_subscriber::{fmt, EnvFilter};

const LOG_TOPIC: &str = "system.logs";

/// Initialise logging for a service. Call once at the top of `main`.
/// Falls back to stdout-only if the Kafka producer can't be created.
pub fn init(service: &str) {
    let brokers = std::env::var("REDPANDA_BROKERS").unwrap_or_else(|_| "redpanda:9092".into());
    let level = std::env::var("LOG_LEVEL").unwrap_or_else(|_| "info".into());
    let filter = EnvFilter::new(level);
    let stdout = fmt::layer().with_ansi(false);

    match build_producer(&brokers) {
        Ok(producer) => {
            tracing_subscriber::registry()
                .with(filter)
                .with(stdout)
                .with(KafkaLayer { producer, service: service.to_string() })
                .init();
            tracing::info!(event = "service_start", service = service, "ravion-log: shipping to {LOG_TOPIC}");
        }
        Err(e) => {
            tracing_subscriber::registry().with(filter).with(stdout).init();
            eprintln!("ravion-log: kafka producer init failed ({e}); stdout only");
        }
    }
}

fn build_producer(brokers: &str) -> Result<ThreadedProducer<rdkafka::producer::DefaultProducerContext>, rdkafka::error::KafkaError> {
    ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .set("queue.buffering.max.ms", "100")   // small linger; logging is not latency-critical
        .set("compression.type", "lz4")
        .create()
}

struct KafkaLayer {
    producer: ThreadedProducer<rdkafka::producer::DefaultProducerContext>,
    service: String,
}

impl<S: Subscriber> Layer<S> for KafkaLayer {
    fn on_event(&self, event: &Event<'_>, _ctx: Context<'_, S>) {
        let mut fields = Map::new();
        event.record(&mut JsonVisitor(&mut fields));

        let take_str = |m: &mut Map<String, Value>, k: &str| {
            m.remove(k).and_then(|v| match v {
                Value::String(s) => Some(s),
                other => Some(other.to_string()),
            })
        };
        let message = take_str(&mut fields, "message").unwrap_or_default();
        let strategy_id = take_str(&mut fields, "strategy_id").unwrap_or_default();
        let trace_id = take_str(&mut fields, "trace_id").unwrap_or_default();

        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default();
        let ist = FixedOffset::east_opt(5 * 3600 + 30 * 60).unwrap();
        let ts_iso = Utc
            .timestamp_opt(now.as_secs() as i64, now.subsec_nanos())
            .single()
            .map(|dt| dt.with_timezone(&ist).format("%Y-%m-%d %H:%M:%S%.3f").to_string())
            .unwrap_or_default();

        let payload = serde_json::json!({
            "ts":          ts_iso,
            "ts_epoch":    now.as_secs_f64(),
            "level":       level_name(event.metadata().level()),
            "service":     self.service,
            "strategy_id": strategy_id,
            "trace_id":    trace_id,
            "message":     message,
            "context":     Value::Object(fields),
        });

        // Non-blocking; if the queue is full we drop the line — never block a service on logging.
        let body = payload.to_string();
        let _ = self.producer.send(BaseRecord::<(), str>::to(LOG_TOPIC).payload(&body));
    }
}

/// Match the Python convention stored in the `logs` table (WARN -> WARNING).
fn level_name(level: &tracing::Level) -> &'static str {
    match *level {
        tracing::Level::ERROR => "ERROR",
        tracing::Level::WARN => "WARNING",
        tracing::Level::INFO => "INFO",
        tracing::Level::DEBUG => "DEBUG",
        tracing::Level::TRACE => "TRACE",
    }
}

/// Collects tracing event fields into a JSON map.
struct JsonVisitor<'a>(&'a mut Map<String, Value>);

impl Visit for JsonVisitor<'_> {
    fn record_str(&mut self, field: &Field, value: &str) {
        self.0.insert(field.name().into(), Value::String(value.into()));
    }
    fn record_i64(&mut self, field: &Field, value: i64) {
        self.0.insert(field.name().into(), Value::from(value));
    }
    fn record_u64(&mut self, field: &Field, value: u64) {
        self.0.insert(field.name().into(), Value::from(value));
    }
    fn record_f64(&mut self, field: &Field, value: f64) {
        self.0.insert(field.name().into(), Value::from(value));
    }
    fn record_bool(&mut self, field: &Field, value: bool) {
        self.0.insert(field.name().into(), Value::Bool(value));
    }
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        // The log message itself arrives as the special "message" field.
        self.0.insert(field.name().into(), Value::String(format!("{value:?}")));
    }
}
