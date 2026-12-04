# Redis orders — Python *or* PHP produces, Go *or* Java consumes

A producer publishes canonical BabelQueue envelopes to a Redis queue; a **Go** or
**Java** service reads the *same* queue and routes by URN. Same wire envelope,
different languages, one broker — no PHP `serialize()`, no language-specific
format. The producer can be **Python** or **PHP** (or any SDK) — the consumer
doesn't know or care which one wrote the message; it only sees the canonical
envelope and `meta.lang`.

Every SDK uses the identical reliable-queue pattern (`RPUSH` to produce, `BLMOVE`
to a `:processing` list to reserve, `LREM` to ack), so they interoperate on the
plain `orders` Redis list.

## Run it

```bash
# 1) start Redis
docker compose up -d            # or: docker run -d -p 6379:6379 redis:7
```

Then run **one** producer:

```bash
# 2a) producer — Python
cd producer-python
python -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt
python produce.py
cd ..
```

```bash
# 2b) producer — PHP   (needs babelqueue/php-sdk ^1.0, which ships RedisTransport)
cd producer-php
composer install
php produce.php
cd ..
```

Then run **one** consumer:

```bash
# 3a) consumer — Go
cd consumer-go
go run .
```

Expected consumer output — a Go program reading messages it never produced. Note
**`produced by "php"`** (or `"python"` if you ran that producer): the data,
`trace_id` and unicode all survive the language boundary.

```
[go] order created  id=1042 amount=99.9 USD  trace=…  (produced by "php")
[go] order created  id=1043 amount=12.5 EUR  trace=…  (produced by "php")
[go] item indexed   sku=WIDGET-1 title="Café Widget ☕"  (produced by "php")
[go] processed 3 message(s) — same envelope, different language.
```

```bash
# 3b) consumer — Java   (needs babelqueue-redis 1.0.0 — once it lands on Maven
#     Central this resolves automatically; before then, build it into ~/.m2 with
#     `mvn -f ../../../babelqueue-java/pom.xml install -DskipTests -Djacoco.skip=true` then
#     `mvn -f ../../../babelqueue-java-redis/pom.xml install -DskipTests -Djacoco.skip=true`)
cd consumer-java
mvn -q compile exec:java          # REDIS_URL env-configurable (default redis://localhost:6379/0)
```

## Proven: PHP produces → Java consumes (live, over a real Redis)

The Java consumer (`consumer-java/`) reserves with `BLMOVE orders orders:processing`
and acks with `LREM` — the identical §1 reliable-queue convention the PHP producer's
`RPUSH` feeds. Running the PHP producer (`producer-php/produce-shipped.php`, 3×
`orders:created` + 1× `orders:shipped`, `lang=php`) and then `mvn -q compile exec:java`
captured this — a **Java** program reading messages a **PHP** SDK wrote, routed by URN,
with the producer's `lang`, intact data (note the unicode carrier) and preserved
`trace_id` surviving the language boundary:

```
[java] orders:created  order_id=1042  amount=99.9 USD  from lang=php  trace=dd3e7352-8242-4dc5-8d8f-e9163f185cc9
[java] orders:created  order_id=1043  amount=12.5 EUR  from lang=php  trace=3c046f11-868b-432c-bc90-62d909584a93
[java] orders:created  order_id=1044  amount=7.25 GBP  from lang=php  trace=e3fb4277-4aca-4844-9c10-c43d93171c58
[java] orders:shipped  order_id=1042  carrier=DHL Express ✈  from lang=php  trace=b9cf2f99-9ba9-4206-81a8-44611c7f97d8
[java] processed 4 message(s) — same envelope, different language.
```

After the run both `orders` and `orders:processing` are empty (`LLEN` = 0): every
message was reserved and acked. The Redis list element **is** the raw canonical
envelope — no wrapping, no PHP `serialize()`.

## PHP (Laravel layout) produces → Rust consumes

The pair above shares the plain `orders` list. A **Laravel** `babelqueue-redis` connection — and
the zset layout every SDK's Redis transport defaults to (broker-bindings.md §1.1) — uses a
different structure: the ready list `queues:orders` plus a wake-up token on `queues:orders:notify`
(`:delayed` / `:reserved` for delayed and in-flight messages). The **Rust** SDK
([`babelqueue-rust`](https://github.com/BabelQueue/babelqueue-rust), `babelqueue-redis`) reads that
layout by default, so this pair uses it end to end:

```bash
# 1) start Redis (REDIS_PORT=16379 docker compose up -d, if 6379 is taken; then export
#    BROKER_URL=redis://localhost:16379/0 for the two programs below)
docker compose up -d

# 2) producer — PHP, writing the Laravel layout (RedisTransport::LARAVEL_KEY_PREFIX)
cd producer-php-laravel
composer install
php produce.php
cd ..

# 3) consumer — Rust (needs Rust 1.88+)
cd consumer-rust
cargo run --release
```

Expected consumer output — a Rust program reading messages a PHP SDK wrote, with the producer's
`trace_id` (printed by both programs) and the unicode title intact:

```
[rust] order created  id=1042 amount=99.9 USD  trace=…  (produced by "php")
[rust] order created  id=1043 amount=12.5 EUR  trace=…  (produced by "php")
[rust] item indexed   sku=WIDGET-1 title="Café Widget ☕"  trace=…  (produced by "php")
[rust] processed 3 message(s) — same envelope, different language.
```

`consumer-rust` builds the two crates from a pinned commit of the public `babelqueue-rust`
repository (`Cargo.toml`), so it needs nothing but network access. To build against a local
checkout instead, point cargo at it without editing the manifest:

```bash
cargo run --release \
  --config 'patch."https://github.com/BabelQueue/babelqueue-rust".babelqueue.path="../../../babelqueue-rust/crates/babelqueue"' \
  --config 'patch."https://github.com/BabelQueue/babelqueue-rust".babelqueue-redis.path="../../../babelqueue-rust/crates/babelqueue-redis"'
```

Once `babelqueue` and `babelqueue-redis` 0.1.0 are on crates.io, the two git dependencies become
`babelqueue = "0.1"` and `babelqueue-redis = "0.1"`. The nightly interop workflow runs this pair
as the `redis (php laravel layout -> rust)` job.

## Swap the ends

The queue carries the canonical envelope, so any SDK can be on either side:

- **PHP producer:** `EnvelopeCodec::fromJob(...)` + `RedisTransport::publish(...)`
  (framework-less core), or Laravel/Symfony on a `babelqueue-*` connection.
- **Go producer:** `babelqueue.Make(...)` + `transport.Publish(...)`, or build the
  same `App` and call `app.Publish(...)`.
- **Python consumer:** `@app.handler("urn:...")` + `app.run()`.
- **Rust consumer:** `App::new(RedisTransport::connect(url).await?)` + `app.handle("urn:...", handler)` + `app.run(shutdown)`, as in `consumer-rust/` above.
- **Java consumer:** `RedisConsumer.builder(redis, "orders").handler("urn:...", h).poll()`
  / `.run()` (Lettuce), as in `consumer-java/` above.

Node and .NET read/write the identical envelope on their own framework
transports — see [babelqueue.com](https://babelqueue.com).
