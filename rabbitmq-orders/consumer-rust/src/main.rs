//! Consumer (Rust) — reads the same RabbitMQ "orders" queue a Python service produced to, and
//! routes each message to a handler by URN. It never knows which language wrote the message; it
//! only sees the canonical envelope (§2 of the broker-bindings contract). Consume is `basic.get`
//! plus a manual ack: a message is acknowledged only after its handler returns.
//!
//!     cargo run --release
//!
//! `BROKER_URL` (default `amqp://guest:guest@localhost:5672/%2f`) and `CONSUME_MESSAGES` (default 4)
//! are env-configurable. The vhost is `%2f`: this client reads a bare trailing `/` as an empty vhost
//! (AMQP URI rules), where the Python and Node clients read it as the default vhost `/`.

use std::process::ExitCode;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use babelqueue::{App, HandlerError};
use babelqueue_rabbitmq::RabbitMqTransport;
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
        Ok(handled) => {
            println!("[rust] done — handled {handled} message(s).");
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("[rust] consumer failed: {error}");
            ExitCode::FAILURE
        }
    }
}

async fn run() -> Result<usize, Box<dyn std::error::Error>> {
    let url = std::env::var("BROKER_URL")
        .unwrap_or_else(|_| "amqp://guest:guest@localhost:5672/%2f".to_owned());
    let target: usize = std::env::var("CONSUME_MESSAGES")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(4);

    let transport = RabbitMqTransport::new(url);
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

    println!("[rust] consuming from '{QUEUE}' until {target} message(s) handled...");

    // Drain what is queued, then stop (a pop waits one poll timeout on the empty queue and returns
    // nothing). For a long-running worker use `app.run(shutdown)`.
    tokio::time::timeout(Duration::from_secs(30), app.drain(QUEUE, target))
        .await
        .map_err(|_| "timed out draining the queue")??;
    transport.close().await?;
    Ok(handled.load(Ordering::SeqCst))
}
