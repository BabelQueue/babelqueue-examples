# Kafka orders — Java · PHP produce, Go · PHP · Rust consume

A **Java** producer *or* a **PHP** producer publishes canonical BabelQueue envelopes to an
Apache Kafka topic; a **Go**, **PHP** *or* **Rust** service reads the *same* topic and routes by
URN. Same wire envelope, different languages, one broker — no PHP `serialize()`, no
language-specific format. A consumer never knows which language wrote the record; it only sees the
canonical envelope and `meta.lang`. PHP reaches Kafka — both **produce and consume** — over
**`ext-rdkafka`** (the only mature PHP Kafka client — an opt-in, GR-7-relaxed path,
[ADR-0019](https://babelqueue.com/docs/spec/1.x/broker-bindings#apache-kafka)).

Each SDK uses the [§6 Kafka binding](https://babelqueue.com/docs/spec/1.x/broker-bindings#apache-kafka):
the record **value** is the envelope JSON, the contract fields are mirrored onto `bq-` record
headers (`bq-job` = URN, `bq-trace-id`, `bq-message-id`, …) so a consumer routes and traces
without decoding the body, and the record timestamp mirrors `meta.created_at`. Consume is
**process-then-commit** (manual offset commit, at-least-once); `bq-attempts` is the
authoritative attempt counter.

The demo runs against **Redpanda** — a single-binary, Kafka-API-compatible broker — so it
needs no managed Kafka. Point `KAFKA_BROKERS` at any Kafka cluster to run it there unchanged.

## Run it

```bash
# 1) start Redpanda (Kafka API on 9092)
docker compose up -d
# wait until healthy (~10s): docker compose ps
docker compose exec redpanda rpk topic create orders   # create the work topic
```

```bash
# 2) producer — pick one (both emit byte-identical envelopes)

# Java   (needs com.babelqueue:babelqueue-kafka ^1.0)
cd producer-java && mvn compile exec:java

# …or PHP   (needs babelqueue/php-sdk ^1.3 + the ext-rdkafka extension)
cd producer-php && composer install && php produce.php
```

```bash
# 3) consumer — pick one (both read the same topic, route by URN)

# Go   (needs babelqueue-go/kafka ^1.0)
cd consumer-go && go run .

# …or PHP over ext-rdkafka, process-then-commit   (needs babelqueue/php-sdk ^1.6 + the ext-rdkafka extension)
cd consumer-php && composer install && php consume.php

# …or Rust over rdkafka, process-then-commit   (needs Rust 1.88+, a C/C++ compiler + make, and a
# babelqueue-rust checkout, see below; KAFKA_BROKERS is required, there is no default)
cd consumer-rust && KAFKA_BROKERS=localhost:9092 cargo run --release
```

The Go consumer (a new group reads from the earliest offset) prints each order as it routes
it by URN. Producing from **PHP** (`lang=php`), the Go side reads the same shape it reads from
Java — proven live over Redpanda:

```
[go] orders:created  order_id=3001  amount=19.99  from lang=php  trace=769c9e53-…  attempts=0
[go] orders:created  order_id=3002  amount=39.98  from lang=php  trace=f70c10dc-…  attempts=0
[go] orders:created  order_id=3003  amount=59.97  from lang=php  trace=6dfb4fe6-…  attempts=0
[go] orders:shipped  order_id=3002  carrier=DHL Express ✈  from lang=php
```

(Run `producer-java` instead and the same consumer prints `from lang=java` — the consumer
code is identical; only `meta.lang` differs.)

`KAFKA_BROKERS` (both sides, default `localhost:9092`; the Rust consumer has **no** default and
refuses to start without it) and `CONSUME_SECONDS` (consumer, default `20`) are configurable via
env vars.

## Java · PHP produce → Rust consumes

The **Rust** SDK ([`babelqueue-rust`](https://github.com/BabelQueue/babelqueue-rust),
`babelqueue-kafka`, on [`rdkafka`](https://crates.io/crates/rdkafka) / librdkafka — the same engine
as the Python, .NET and PHP SDKs) joins the group `orders-workers`, routes by URN and commits the
offset after each handler. It stops after `CONSUME_MESSAGES` (default `4`) records or
`CONSUME_SECONDS`, whichever comes first. Producing from **Java**, it prints:

```
[rust] consuming from 'orders' for up to 20s (group 'orders-workers')...
[rust] orders:created  order_id=1001  amount=19.99  from lang=java  trace=65bfc600-…  attempts=0
[rust] orders:created  order_id=1002  amount=39.98  from lang=java  trace=e03058c1-…  attempts=0
[rust] orders:created  order_id=1003  amount=59.97  from lang=java  trace=4548127a-…  attempts=0
[rust] orders:shipped  order_id=1002  carrier=DHL  from lang=java
[rust] done — handled 4 record(s).
```

A second run of the same group handles `0` records and `rpk group describe orders-workers` shows
`TOTAL-LAG 0`: the offsets were committed. (Run `producer-php` instead and the same consumer
prints `from lang=php`; only `meta.lang` differs.)

**Temporary dependency.** `babelqueue-kafka` 0.1 and `babelqueue` 0.3 are not on crates.io yet, so
`consumer-rust/Cargo.toml` points at a sibling checkout (`../../../babelqueue-rust`, branch
`plan/x29-followup`). The release step replaces those path dependencies with the crates.io
versions. The nightly interop workflow runs this pair as the `kafka (java -> rust)` job.

## What this proves

- **One envelope, three languages.** Java's `KafkaPublisher`, PHP's `KafkaTransport`
  (`ext-rdkafka`) and Go's `kafka.Transport` agree on the byte-identical envelope value and the
  §6 `bq-` header projection — Java **or** PHP can produce, Go reads either unchanged.
- **URN routing without decoding.** The consumer routes on the `bq-job` header
  (`urn:babel:orders:created` vs `urn:babel:orders:shipped`); it never parses a record it has
  no handler for.
- **Trace propagation.** Each record's `trace_id` survives the hop unchanged.
- **`attempts` from the authoritative header.** A first delivery reads `attempts = 0` from
  `bq-attempts` (Kafka has no native delivery count; the header is the home).
- **Process-then-commit.** The Go and Rust consumers commit the offset only after the handler
  returns (at-least-once).
- **Rust reads it too.** `babelqueue-kafka`'s `KafkaTransport` reads the **Java**-produced
  records unchanged (`from lang=java`, `attempts` from `bq-attempts`) and leaves the group with
  no lag.
- **PHP consumes too — produce *and* consume over `ext-rdkafka`.** PHP's `KafkaConsumer` reads a
  **Java**-produced record, routes it by URN (`from lang=java`), takes `attempts` from the
  authoritative `bq-attempts` header, and commits the offset only after the handler succeeds
  (process-then-commit) — proven live:

  ```
  [php] urn:babel:orders:created   data={"amount":19.99,"order_id":1001}  from lang=java  attempts=0
  [php] urn:babel:orders:created   data={"amount":39.98,"order_id":1002}  from lang=java  attempts=0
  [php] urn:babel:orders:created   data={"amount":59.97,"order_id":1003}  from lang=java  attempts=0
  [php] urn:babel:orders:shipped   data={"carrier":"DHL","order_id":1002}  from lang=java  attempts=0
  ```

## Cleanup

```bash
docker compose down
```
