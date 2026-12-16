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
     *     uri?: string,
     *     servers?: string|list<string>,
     *     username?: string,
     *     password?: string,
     *     sasl_mechanism?: 'SCRAM-SHA-512'|'SCRAM-SHA-256'|'DIGEST-SHA-256'|'PLAIN'|'EXTERNAL',
     *     tls?: bool|array{server_name?: string, ca_file?: string, cert_file?: string, key_file?: string},
     *     timeout?: int|float,
     *     max_retries?: int,
     *     oauth_token?: string,
     *     clusters?: array<string, string|list<string>>,
     *     server_failure_timeout?: int|float,
     *     intelligence?: 'basic'|'hash_distribution_aware',
     * } $options
     * @throws Exception
     * @throws \ValueError
     */
    public function __construct(?array $options = null) {}

    public function cache(string $name): Cache {}
    public function admin(): Admin {}
    public function counters(): Counters {}
    public function multimap(string $name, bool $duplicates = false): Multimap {}
    public function nearCache(string $name, int $size = 1000): NearCache {}
    public function registerProtoSchema(string $name, string $schema): void {}
    /** @return array<string, string> */
    public function protoSchemaErrors(): array {}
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
    public function defineWeak(string $name, int $initial = 0, int $concurrency = 16, bool $persistent = false): bool {}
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
    public function listen(): CounterListener {}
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
    public function listen(): CounterListener {}
    public function value(): int {}
    public function add(int $delta): void {}
    public function increment(): void {}
    public function decrement(): void {}
    public function reset(): void {}
    public function remove(): void {}
}

/** Obtained from Client::cache(); it cannot be constructed directly. */
class Multimap
{
    public function getName(): string {}
    public function supportsDuplicates(): bool {}
    /** @return list<string> */
    public function get(string $key): array {}
    /** @return ?array{values: list<string>, version: int, created: ?int, last_used: ?int, lifespan: ?int, max_idle: ?int} */
    public function getWithMetadata(string $key): ?array {}
    public function put(string $key, string $value, int $ttl = 0): void {}
    public function remove(string $key): bool {}
    public function removeValue(string $key, string $value): bool {}
    public function containsKey(string $key): bool {}
    public function containsValue(string $value): bool {}
    public function containsEntry(string $key, string $value): bool {}
    public function size(): int {}
}

/** Only usable inside the callable given to `Cache::transaction`. */
class Transaction
{
    public function get(string $key): ?string {}
    public function put(string $key, string $value, int $ttl = 0): void {}
    public function remove(string $key): void {}
}

/** @implements \Iterator<string, string> */
class CacheIterator implements \Iterator
{
    public function rewind(): void {}
    public function valid(): bool {}
    public function current(): ?string {}
    public function key(): ?string {}
    public function next(): void {}
}

class NearCache
{
    public function getName(): string {}
    public function get(string $key): ?string {}
    public function put(string $key, string $value, int $ttl = 0): void {}
    public function remove(string $key): bool {}
    public function clear(): void {}
    /** @return array{hits: int, misses: int, invalidations: int} */
    public function statistics(): array {}
}

class Listener
{
    /** @return ?array{type: 'created'|'modified'|'removed'|'expired'|'custom'|'unknown', key: string, version: ?int, retried: bool} */
    public function next(float $timeout = 1.0): ?array {}
    public function close(): void {}
}

final class ContinuousQueryListener
{
    /** @return ?array{type: 'joining'|'updated'|'leaving'|'unknown', key: string, value: ?string, columns: ?list<scalar|null>, retried: bool} */
    public function next(float $timeout = 1.0): ?array {}
    public function close(): void {}
}

class CounterListener
{
    /** @return ?array{old_value: int, new_value: int, old_state: string, new_state: string} */
    public function next(float $timeout = 1.0): ?array {}
    public function close(): void {}
}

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
    public function iterate(int $batch = 100): CacheIterator {}
    /** @param list<'created'|'modified'|'removed'|'expired'>|null $events */
    public function listen(?array $events = null, bool $existing = false): Listener {}
    /** @param array<string, scalar|null>|null $params */
    public function continuousQuery(string $ickle, ?array $params = null, bool $existing = false): ContinuousQueryListener {}
    /** @param callable(Transaction): mixed $body */
    public function transaction(callable $body): bool {}
    /**
     * @param array<string, scalar|null>|null $params
     * @return array{hit_count: int, hit_count_exact: bool, rows: list<string|list<scalar|null>>}
     */
    public function query(string $ickle, ?array $params = null, ?int $offset = null, ?int $limit = null): array {}
    /** @param array<string, scalar|null>|null $params */
    public function executeStatement(string $ickle, ?array $params = null): int {}
    /** @param callable(string): mixed $callback */
    public function getStream(string $key, callable $callback, int $batch = 65536): bool {}
    /** @param iterable<string> $chunks */
    public function putStream(string $key, iterable $chunks, int $ttl = 0): void {}
    /** @param array<string, string>|null $params */
    public function execute(string $task, ?array $params = null): string {}
}

/**
 * The format the Java client and the other clients store keys and values
 * in. Wrap keys and values with it to share a cache with them; encode
 * messages with any Protobuf library, such as google/protobuf.
 */
final class ProtoStream
{
    public static function wrapString(string $value): string {}
    /** Java `Integer`. @throws \ValueError outside the 32-bit range. */
    public static function wrapInt32(int $value): string {}
    /** Java `Long`. */
    public static function wrapInt64(int $value): string {}
    public static function wrapBool(bool $value): string {}
    public static function wrapDouble(float $value): string {}
    /** Java `byte[]`. */
    public static function wrapBytes(string $value): string {}
    /** @param string $type_name the full Protobuf name, `package.Message` */
    public static function wrapMessage(string $type_name, string $message): string {}
    public static function wrapMessageWithId(int $type_id, string $message): string {}
    /**
     * A uint64 above PHP_INT_MAX comes back as a numeric string.
     * @return array{type: 'string'|'int32'|'int64'|'uint32'|'uint64'|'bool'|'double'|'float'|'bytes'|'null', value: scalar|null}|array{type: 'message', type_name: ?string, type_id: ?int, message: string}
     * @throws \ValueError for bytes that are not a WrappedMessage
     */
    public static function unwrap(string $wrapped): array {}
}

}

namespace {
    /** @return array{pid: int, thread: int, runtime_pid: ?int, clients: int, connects: int, max_clients: int} */
    function infinispan_process_info(): array {}
}
