//! Consumer (Rust) — reads the same Kafka "orders" topic a Java or PHP service produced to, and
//! routes each record to a handler by URN. It never knows which language wrote the record; it
//! only sees the canonical envelope (§6 of the broker-bindings contract). Consume is
//! process-then-commit: the offset advances only after the handler returns.
//!
//!     KAFKA_BROKERS=localhost:9092 cargo run --release
//!
//! `KAFKA_BROKERS` is required (there is no default broker). `CONSUME_SECONDS` (default 20) bounds
//! the run, which also ends as soon as `CONSUME_MESSAGES` (default 4) records are handled.

use std::future::poll_fn;
use std::process::ExitCode;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::Poll;
use std::time::{Duration, Instant};

use babelqueue::{App, HandlerError};
use babelqueue_kafka::{DEFAULT_RETRY_TIERS, KafkaTransport, Options};
use serde_json::Value;

const QUEUE: &str = "orders";

/// Renders a JSON value for the log line: strings bare, everything else as JSON.
fn show(value: Option<&Value>) -> String {
    match value {
        Some(Value::String(text)) => text.clone(),
        Some(other) => other.to_string(),
        None => String::from("null"),
    }
}

/// Reads a positive integer from the environment, falling back to `default`.
fn env_number(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}

#[tokio::main]
async fn main() -> ExitCode {
    match run().await {
        Ok(handled) => {
            println!("[rust] done — handled {handled} record(s).");
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("[rust] consumer failed: {error}");
            ExitCode::FAILURE
        }
    }
}

async fn run() -> Result<usize, Box<dyn std::error::Error>> {
    let brokers = std::env::var("KAFKA_BROKERS")
        .ok()
        .filter(|value| !value.is_empty())
        .ok_or("KAFKA_BROKERS is not set (host:port of the Kafka broker; there is no default)")?;
    let seconds = env_number("CONSUME_SECONDS", 20);
    let target = usize::try_from(env_number("CONSUME_MESSAGES", 4))?;

    let options = Options::new(brokers)
        .group_id("orders-workers")
        .retry_tiers(DEFAULT_RETRY_TIERS);
    let transport = KafkaTransport::new(options);
    let mut app = App::new(transport.clone())
        .queue(QUEUE)
        .poll_timeout(Duration::from_secs(1))
        .with_releaser();

    let handled = Arc::new(AtomicUsize::new(0));

    let counter = Arc::clone(&handled);
    app.handle("urn:babel:orders:created", move |env, _delivery| {
        let counter = Arc::clone(&counter);
        async move {
            let data: Value = env.data().map_err(|e| HandlerError::msg(e.to_string()))?;
            println!(
                "[rust] orders:created  order_id={}  amount={}  from lang={}  trace={}  attempts={}",
                show(data.get("order_id")),
                show(data.get("amount")),
                env.meta().lang(),
                env.trace_id(),
                env.attempts(),
            );
            counter.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    });
    let counter = Arc::clone(&handled);
    app.handle("urn:babel:orders:shipped", move |env, _delivery| {
        let counter = Arc::clone(&counter);
        async move {
            let data: Value = env.data().map_err(|e| HandlerError::msg(e.to_string()))?;
            println!(
                "[rust] orders:shipped  order_id={}  carrier={}  from lang={}",
                show(data.get("order_id")),
                show(data.get("carrier")),
                env.meta().lang(),
            );
            counter.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    });

    println!("[rust] consuming from '{QUEUE}' for up to {seconds}s (group 'orders-workers')...");

    // Stop when enough records are handled or the time is up. The consume loop checks this between
    // pops; the first pops can return nothing while the consumer joins its group.
    let deadline = Instant::now() + Duration::from_secs(seconds);
    let progress = Arc::clone(&handled);
    let shutdown = poll_fn(move |_| {
        if progress.load(Ordering::SeqCst) >= target || Instant::now() >= deadline {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    });
    app.run(shutdown).await?;
    transport.close().await?;
    Ok(handled.load(Ordering::SeqCst))
}
