<?php

/**
 * Producer (PHP, Laravel layout) — publishes canonical BabelQueue envelopes the way a Laravel
 * `babelqueue-redis` connection does, so a consumer in *any other language* that speaks the same
 * layout can read them.
 *
 *   composer install
 *   php produce.php
 *
 * Unlike ../producer-php (a plain `RPUSH orders` list), this one passes
 * RedisTransport::LARAVEL_KEY_PREFIX: each message goes to the ready list `queues:orders` plus a
 * wake-up token on `queues:orders:notify` in one atomic script — Laravel's own `RedisQueue::pushRaw()`
 * — which is the zset layout of broker-bindings.md section 1.1 (canonical; the plain list stays the
 * default of the SDK transports that have it, so a consumer has to opt in; Rust reads this one by
 * default). The envelope itself is byte-for-byte the same in both layouts.
 */

declare(strict_types=1);

require __DIR__ . '/vendor/autoload.php';

use BabelQueue\Codec\EnvelopeCodec;
use BabelQueue\Contracts\PolyglotJob;
use BabelQueue\Transport\RedisTransport;
use Predis\Client;

/** A generic producible message: a stable URN + a pure-JSON payload. */
final class OrderMessage implements PolyglotJob
{
    /**
     * @param  array<string, mixed>  $data
     */
    public function __construct(
        private readonly string $urn,
        private readonly array $data,
    ) {
    }

    public function getBabelUrn(): string
    {
        return $this->urn;
    }

    /**
     * @return array<string, mixed>
     */
    public function toPayload(): array
    {
        return $this->data;
    }
}

$brokerUrl = getenv('BROKER_URL') ?: 'redis://localhost:6379/0';
$queue = getenv('QUEUE') ?: 'orders';

$transport = new RedisTransport(new Client($brokerUrl), $queue, RedisTransport::LARAVEL_KEY_PREFIX);
$keys = RedisTransport::keys($queue);

$messages = [
    new OrderMessage('urn:babel:orders:created', ['order_id' => 1042, 'amount' => 99.90, 'currency' => 'USD']),
    new OrderMessage('urn:babel:orders:created', ['order_id' => 1043, 'amount' => 12.50, 'currency' => 'EUR']),
    new OrderMessage('urn:babel:catalog:item.indexed', ['sku' => 'WIDGET-1', 'title' => 'Café Widget ☕']),
];

foreach ($messages as $message) {
    $envelope = EnvelopeCodec::fromJob($message, $queue);
    $transport->publish(EnvelopeCodec::encode($envelope), $queue);

    printf(
        "[php] published %s  id=%s  trace=%s  data=%s\n",
        $envelope['job'],
        $envelope['meta']['id'],
        $envelope['trace_id'],
        json_encode($envelope['data'], JSON_UNESCAPED_UNICODE | JSON_UNESCAPED_SLASHES),
    );
}

printf(
    "[php] %d message(s) on the Laravel-layout list '%s' (+ '%s') — now run the Go (REDIS_LAYOUT=laravel) or Rust consumer.\n",
    count($messages),
    $keys['ready'],
    $keys['notify'],
);
