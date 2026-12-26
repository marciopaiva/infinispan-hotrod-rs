<div align="center">

<img src="../docs/assets/logo.svg" width="96" alt="">

# Infinispan extension for PHP

**Talk to [Infinispan](https://infinispan.org) and Red Hat Data Grid from PHP, over their binary protocol.**

[![CI](https://img.shields.io/github/actions/workflow/status/marciopaiva/infinispan-hotrod-rs/ci.yml?branch=main&style=flat-square&label=CI)](https://github.com/marciopaiva/infinispan-hotrod-rs/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/marciopaiva/infinispan-php?style=flat-square&label=release&color=6366f1)](https://github.com/marciopaiva/infinispan-php/releases)
[![PHP](https://img.shields.io/packagist/dependency-v/marciopaiva/infinispan-php/php?style=flat-square&color=6366f1)](https://packagist.org/packages/marciopaiva/infinispan-php)

[Guide](https://marciopaiva.github.io/infinispan-php/) · [Install](#install) · [Usage](#usage) · [Frameworks](#frameworks) · [Changelog](CHANGELOG.md)

</div>

- **Keeps connections open** across requests: a PHP-FPM worker connects once and reuses the connection
- **Cluster aware**: talks to the node that owns each key, and fails over when a node goes away
- **Stores bytes as they are**: use `serialize`, `igbinary` or JSON, as you prefer
- **PHP-FPM and FrankenPHP**: tested on PHP 8.2 to 8.5

The extension is pre-1.0: the API may still change.

## Install

```shell
pie install marciopaiva/infinispan-php
```

[PIE](https://github.com/php/pie) 1.6.0 or newer installs a prebuilt binary:

| System | Builds |
|---|---|
| Linux, glibc 2.28 or newer (RHEL 8, Debian 11, Ubuntu 20.04) or musl | x86_64 and arm64, thread-safe or not |
| macOS 12 or newer, with the Xcode Command Line Tools | Apple Silicon and Intel, not thread-safe |

The server must be Infinispan 15.0 or newer. Windows is not supported.

## Usage

```php
$client = new Infinispan\Client([
    'servers' => ['127.0.0.1:11222'],
    'username' => 'admin',
    'password' => 'secret',
]);
$cache = $client->cache('my-cache');

$cache->put('user:42', serialize($user), 300);      // TTL in seconds
$user = unserialize($cache->get('user:42') ?? 'N;');

$cache->putIfAbsent('lock:report', 'worker-1', 30); // true if stored
$cache->getMultiple(['a', 'b']);                    // ['a' => ..., 'b' => null]
```

The [guide](https://marciopaiva.github.io/infinispan-php/) covers [TLS and authentication](https://marciopaiva.github.io/infinispan-php/#_security), [near caching](https://marciopaiva.github.io/infinispan-php/#_near_caching), [listeners](https://marciopaiva.github.io/infinispan-php/#_event_listeners), [queries](https://marciopaiva.github.io/infinispan-php/#_queries), [transactions](https://marciopaiva.github.io/infinispan-php/#_transactions), [counters](https://marciopaiva.github.io/infinispan-php/#_distributed_counters) and [error handling](https://marciopaiva.github.io/infinispan-php/#_error_handling).

The extension does not support server-side listener filters, tracing, or two administration calls: updating a configuration attribute and assigning an alias.

## Frameworks

| You use | Install |
|---|---|
| Laravel | `composer require marciopaiva/infinispan-laravel` |
| Symfony | `composer require marciopaiva/infinispan-symfony` |
| Any framework (PSR-6, PSR-16, sessions) | `composer require marciopaiva/infinispan-psr` |
| An IDE, PHPStan or Psalm | `composer require --dev marciopaiva/infinispan-stubs` |

## Development

You need Rust 1.88 or newer, `clang` and the PHP development headers (`php8.x-dev` on Debian and Ubuntu).

```shell
cargo build -p infinispan
cargo test -p infinispan

# PHP tests. The 1xx ones need a server
ci/infinispan/setup.sh
cp "$(php-config --extension-dir)/build/run-tests.php" /tmp/
INFINISPAN_LIVE=1 php /tmp/run-tests.php \
  -d extension=$PWD/target/debug/libinfinispan.so php-ext/tests/phpt
ci/infinispan/teardown.sh
```

<details>
<summary><b>Install your own build</b></summary>

```shell
cargo build -p infinispan --release
sudo cp target/release/libinfinispan.so "$(php-config --extension-dir)/infinispan.so"
echo "extension=infinispan" | sudo tee /etc/php/8.3/mods-available/infinispan.ini
sudo phpenmod infinispan
```

</details>

<details>
<summary><b>Changing the API? Update the stub</b></summary>

`infinispan.stub.php` is written by hand. CI fails when its signatures differ from the extension's:

```shell
php -d extension=$PWD/target/debug/libinfinispan.so php-ext/tests/stub-signatures.php > /tmp/ext.txt
php php-ext/tests/stub-signatures.php php-ext/infinispan.stub.php | diff - /tmp/ext.txt
```

</details>

The design is recorded in [ADR 0031](../docs/adr/0031-php-extension-design.md).

## License

[MIT](../LICENSE-MIT) or [Apache-2.0](../LICENSE-APACHE), at your option.
