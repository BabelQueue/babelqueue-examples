# Redis orders — Python or PHP produces, Go, Java or Rust consumes

A producer publishes canonical BabelQueue envelopes to a Redis queue; a service in another language
reads the *same* queue and routes by URN. Same wire envelope, different languages, one broker — no
PHP `serialize()`, no language-specific format. The consumer doesn't know or care which SDK wrote
the message; it only sees the canonical envelope and `meta.lang`.

## Which pair uses which key layout

[broker-bindings.md §1.1](https://babelqueue.com/docs/spec/1.x/broker-bindings/) has two Redis
layouts, and a producer and a consumer have to use the same one (a consumer on the other layout just
sees an empty queue):

- **Plain list** (`orders`, reserved into `orders:processing`). Still the default of the PHP core, Python,
  Go and Java transports used here.
- **Laravel / zset layout** (`queues:orders`, a `queues:orders:notify` wake-up list, and `:delayed` /
  `:reserved` sorted sets). The canonical layout, and what a Laravel `babelqueue-redis` connection
  writes. Rust reads it by default; Go has to opt in (`REDIS_LAYOUT=laravel`).

| Producer | Layout | Consumers |
| :--- | :--- | :--- |
| `producer-python` | plain list | `consumer-go`, `consumer-java` |
| `producer-php` | plain list | `consumer-go` (`produce.php`), `consumer-java` |
| `producer-php-laravel` | Laravel / zset | `consumer-go` with `REDIS_LAYOUT=laravel`, `consumer-rust` |

## Start Redis

```bash
docker compose up -d --wait     # or: docker run -d -p 6379:6379 redis:7
```

If 6379 is taken, export the variables instead, in the shell you run everything else from:

```bash
export REDIS_PORT=16379                          # every `docker compose` command below needs it
docker compose up -d --wait
export BROKER_URL=redis://localhost:16379/0      # for the programs you run on the host
export REDIS_URL=redis://localhost:16379/0       # the Java consumer reads this one
```

## Plain list: Python or PHP → Go or Java

Run **one** producer:

```bash
# producer — Python
cd producer-python
python -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt
python produce.py
cd ..
```

```bash
# producer — PHP (babelqueue/php-sdk ^1.0, which ships RedisTransport)
cd producer-php
composer install
php produce.php
cd ..
```

Then run **one** consumer:

```bash
# consumer — Go (needs Go 1.26+)
cd consumer-go
go run .
cd ..
```

Expected consumer output — a Go program reading messages it never produced. Note
**`produced by "php"`** (or `"python"` if you ran that producer): the data,
`trace_id` and unicode all survive the language boundary.

```
[go] order created  id=1042 amount=99.9 USD  trace=…  (produced by "php")
[go] order created  id=1043 amount=12.5 EUR  trace=…  (produced by "php")
[go] item indexed   sku=WIDGET-1 title="Café Widget ☕"  trace=…  (produced by "php")
[go] processed 3 message(s) — same envelope, different language.
```

```bash
# consumer — Java (JDK 17+ and Maven; babelqueue-redis resolves from Maven Central)
cd consumer-java
mvn -q compile exec:java          # REDIS_URL env-configurable (default redis://localhost:6379/0)
cd ..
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

## Laravel layout: PHP → Go

`producer-php-laravel` uses php-sdk's `RedisTransport::LARAVEL_KEY_PREFIX`, so it writes exactly the
keys a Laravel `babelqueue-redis` connection writes. With only Docker installed:

```bash
docker compose run --rm producer-laravel   # composer install + php produce.php
docker compose run --rm consumer-go        # go run . with REDIS_LAYOUT=laravel
```

Or with PHP 8.3+, Composer and Go 1.26+ on the host:

```bash
cd producer-php-laravel
composer install
php produce.php
cd ..
cd consumer-go
REDIS_LAYOUT=laravel go run .
cd ..
```

Expected consumer output, with the same `trace_id` values the producer printed:

```
[go] order created  id=1042 amount=99.9 USD  trace=…  (produced by "php")
[go] order created  id=1043 amount=12.5 EUR  trace=…  (produced by "php")
[go] item indexed   sku=WIDGET-1 title="Café Widget ☕"  trace=…  (produced by "php")
[go] processed 3 message(s) — same envelope, different language.
```

**Reading a real Laravel app's queue:** a stock Laravel app puts its own Redis key prefix
(`database.redis.options.prefix`, e.g. `laravel-database-`) in front of every key. Give the
consumer the full prefix, queue prefix included:
`REDIS_LAYOUT=laravel REDIS_KEY_PREFIX=laravel-database-queues: go run .`
Point it only at a queue that carries BabelQueue messages, not at one shared with ordinary Laravel jobs.

## Laravel layout: PHP → Rust

The **Rust** SDK ([`babelqueue-rust`](https://github.com/BabelQueue/babelqueue-rust),
`babelqueue-redis`) reads the Laravel layout by default:

```bash
# 1) producer — PHP, writing the Laravel layout
cd producer-php-laravel
composer install
php produce.php
cd ..

# 2) consumer — Rust (needs Rust 1.88+)
cd consumer-rust
cargo run --release
cd ..
```

Expected consumer output — a Rust program reading messages a PHP SDK wrote, with the producer's
`trace_id` (printed by both programs) and the unicode title intact:

```
[rust] order created  id=1042 amount=99.9 USD  trace=…  (produced by "php")
[rust] order created  id=1043 amount=12.5 EUR  trace=…  (produced by "php")
[rust] item indexed   sku=WIDGET-1 title="Café Widget ☕"  trace=…  (produced by "php")
[rust] processed 3 message(s) — same envelope, different language.
```

`consumer-rust` uses the published `babelqueue` and `babelqueue-redis` 0.3 crates from crates.io
(`Cargo.toml`), so it needs nothing but network access. To build against a local checkout of
[`babelqueue-rust`](https://github.com/BabelQueue/babelqueue-rust) instead, patch crates.io without
editing the manifest:

```bash
cargo run --release \
  --config 'patch.crates-io.babelqueue.path="../../../babelqueue-rust/crates/babelqueue"' \
  --config 'patch.crates-io.babelqueue-redis.path="../../../babelqueue-rust/crates/babelqueue-redis"'
```

The nightly interop workflow runs this pair
as the `redis (php laravel layout -> rust)` job.

## Swap the ends

The queue carries the canonical envelope, so any SDK can be on either side:

- **PHP producer:** `EnvelopeCodec::fromJob(...)` + `RedisTransport::publish(...)`
  (framework-less core), or Laravel on a `babelqueue-redis` connection (Laravel layout, see above).
- **Go producer:** `babelqueue.Make(...)` + `transport.Publish(...)`, or build the
  same `App` and call `app.Publish(...)` (`bqredis.WithLaravelLayout("")` for the Laravel layout).
- **Python consumer:** `@app.handler("urn:...")` + `app.run()`.
- **Rust consumer:** `App::new(RedisTransport::connect(url).await?)` + `app.handle("urn:...", handler)` + `app.run(shutdown)`, as in `consumer-rust/` above.
- **Java consumer:** `RedisConsumer.builder(redis, "orders").handler("urn:...", h).poll()`
  / `.run()` (Lettuce), as in `consumer-java/` above.

Node and .NET read/write the identical envelope on their own framework
transports — see [babelqueue.com](https://babelqueue.com).
