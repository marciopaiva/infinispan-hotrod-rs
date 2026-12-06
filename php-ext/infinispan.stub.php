<?php

// IDE stub for the infinispan extension. Not loaded by PHP.

namespace Infinispan {

class Exception extends \Exception {}
class ConnectionException extends Exception {}
class TimeoutException extends Exception {}
class AuthenticationException extends Exception {}
class ServerException extends Exception {}
class CounterOutOfBoundsException extends Exception {}
class CounterNotFoundException extends Exception {}

class Client
{
    /**
     * @param array{
     *     servers?: string|list<string>,
     *     username?: string,
     *     password?: string,
     *     sasl_mechanism?: 'SCRAM-SHA-512'|'DIGEST-SHA-256'|'PLAIN',
     *     tls?: bool|array{server_name?: string, ca_file?: string, cert_file?: string, key_file?: string},
     *     timeout?: int|float,
     *     max_retries?: int,
     * } $options
     * @throws Exception
     * @throws \ValueError
     */
    public function __construct(?array $options = null) {}

    public function cache(string $name): Cache {}
    public function admin(): Admin {}
    public function counters(): Counters {}
    /** @return list<array{address: string, cache: string, idle: int, checked_out: int, max: int}> */
    public function poolStatistics(): array {}
}

/** Obtained from Client::admin(). */
class Admin
{
    /** @return list<string> */
    public function cacheNames(): array {}
    public function createCache(string $name, ?string $template = null, ?string $configuration = null, bool $volatile = false): void {}
    public function getOrCreateCache(string $name, ?string $template = null, ?string $configuration = null, bool $volatile = false): void {}
    public function removeCache(string $name): void {}
    public function reindex(string $name): void {}
    public function updateIndexSchema(string $name): void {}
    public function createTemplate(string $name, string $configuration, bool $volatile = false): void {}
    public function removeTemplate(string $name): void {}
}

/** Obtained from Client::counters(). */
class Counters
{
    public function defineStrong(string $name, int $initial = 0, ?int $lower = null, ?int $upper = null, bool $persistent = false): bool {}
    public function defineWeak(string $name, int $initial = 0, int $concurrencyLevel = 16, bool $persistent = false): bool {}
    public function isDefined(string $name): bool {}
    /** @return list<string> */
    public function names(): array {}
    /** @return array{weak: bool, initial: int, lower: ?int, upper: ?int, concurrency_level: ?int, persistent: bool}|null */
    public function configuration(string $name): ?array {}
    public function remove(string $name): void {}
    public function strong(string $name): StrongCounter {}
    public function weak(string $name): WeakCounter {}
}

class StrongCounter
{
    public function getName(): string {}
    public function value(): int {}
    public function addAndGet(int $delta): int {}
    public function incrementAndGet(): int {}
    public function decrementAndGet(): int {}
    public function compareAndSet(int $expect, int $update): bool {}
    public function compareAndSwap(int $expect, int $update): int {}
    public function getAndSet(int $value): int {}
    public function reset(): void {}
    public function remove(): void {}
}

class WeakCounter
{
    public function getName(): string {}
    public function value(): int {}
    public function add(int $delta): void {}
    public function increment(): void {}
    public function decrement(): void {}
    public function reset(): void {}
    public function remove(): void {}
}

/** Obtained from Client::cache(); it cannot be constructed directly. */
class Cache
{
    public function getName(): string {}
    public function get(string $key): ?string {}
    public function put(string $key, string $value, int $ttl = 0): void {}
    public function putIfAbsent(string $key, string $value, int $ttl = 0): bool {}
    public function replace(string $key, string $value, int $ttl = 0): bool {}
    public function remove(string $key): bool {}
    public function containsKey(string $key): bool {}
    /** @return array{value: string, version: int, ttl: int}|null */
    public function getWithVersion(string $key): ?array {}
    public function replaceWithVersion(string $key, string $value, int $version, int $ttl = 0): bool {}
    public function removeWithVersion(string $key, int $version): bool {}
    /**
     * @param list<string> $keys
     * @return array<string, ?string>
     */
    public function getMultiple(array $keys): array {}
    /** @param array<string, string> $values */
    public function putMultiple(array $values, int $ttl = 0): void {}
    public function clear(): void {}
    /** @return array{value: string, version: int, created: ?int, last_used: ?int, lifespan: ?int, max_idle: ?int}|null */
    public function getWithMetadata(string $key): ?array {}
    public function size(): int {}
    public function ping(): void {}
    /** @return array<string, string> */
    public function stats(): array {}
    /** @return array{hits: int, misses: int, stores: int, removes: int, average_read_ms: float, average_store_ms: float, average_remove_ms: float, seconds_since_reset: float} */
    public function clientStatistics(): array {}
}

}

namespace {
    /** @return array{pid: int, runtime_pid: ?int, clients: int, connects: int, max_clients: int} */
    function infinispan_process_info(): array {}
}
