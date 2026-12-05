//! Consumer (Rust) — reads the canonical BabelQueue envelopes a producer in ANY language put on
//! the shared Redis queue, routes them by URN, and shows which language produced each one
//! (`meta.lang`).
//!
//! The Redis transport defaults to the Laravel zset layout (`queues:<name>`), which is what the
//! PHP producer in `../producer-php-laravel` writes.
//!
//!     cargo run --release

use std::process::ExitCode;
use std::time::Duration;

use babelqueue::{App, HandlerError};
use babelqueue_redis::RedisTransport;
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

#[tokio::main]
async fn main() -> ExitCode {
    match run().await {
        Ok(processed) => {
            println!(
                "[rust] processed {processed} message(s) — same envelope, different language."
            );
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("[rust] consumer failed: {error}");
            ExitCode::FAILURE
        }
    }
}

async fn run() -> Result<usize, Box<dyn std::error::Error>> {
    let url = std::env::var("BROKER_URL").unwrap_or_else(|_| "redis://localhost:6379/0".to_owned());
    let transport = RedisTransport::connect(&url).await?;

    let mut app = App::new(transport)
        .queue(QUEUE)
        .poll_timeout(Duration::from_secs(1));

    app.handle("urn:babel:orders:created", |env, _delivery| async move {
        let data: Value = env.data().map_err(|e| HandlerError::msg(e.to_string()))?;
        println!(
            "[rust] order created  id={} amount={} {}  trace={}  (produced by {:?})",
            show(data.get("order_id")),
            show(data.get("amount")),
            show(data.get("currency")),
            env.trace_id(),
            env.meta().lang(),
        );
        Ok(())
    });
    app.handle(
        "urn:babel:catalog:item.indexed",
        |env, _delivery| async move {
            let data: Value = env.data().map_err(|e| HandlerError::msg(e.to_string()))?;
            println!(
                "[rust] item indexed   sku={} title={:?}  trace={}  (produced by {:?})",
                show(data.get("sku")),
                show(data.get("title")),
                env.trace_id(),
                env.meta().lang(),
            );
            Ok(())
        },
    );

    // Drain everything currently queued, then stop (a pop waits one poll timeout on the empty
    // queue and returns nothing). For a long-running worker use `app.run(shutdown)`.
    let processed = tokio::time::timeout(Duration::from_secs(15), app.drain(QUEUE, 0))
        .await
        .map_err(|_| "timed out draining the queue")??;
    Ok(processed)
}
