/// execution-core — pure business logic, no infra dependencies.
///
/// Three modules, zero cmake/openssl build deps:
///   - flattrade  : REST client + marketed-limit pricing
///   - ip_prober  : startup IP latency probe + fastest-url selector
///   - trigger    : OCO bracket registry + synthetic trigger monitor
///
/// The execution-gateway binary imports this crate.
/// Unit tests and integration tests live here so they can build without
/// rdkafka (cmake) or native-tls (OpenSSL headers).
pub mod flattrade;
pub mod ip_prober;
pub mod trigger;
pub mod shm;
