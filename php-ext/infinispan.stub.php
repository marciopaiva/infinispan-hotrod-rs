<?php

// IDE stub for the infinispan extension. Not loaded by PHP.

namespace Infinispan {

class Exception extends \Exception {}
class ConnectionException extends Exception {}
class TimeoutException extends Exception {}
class AuthenticationException extends Exception {}
class ServerException extends Exception {}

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
}

}

namespace {
    /** @return array{pid: int, runtime_pid: ?int, clients: int, connects: int, max_clients: int} */
    function infinispan_process_info(): array {}
}
