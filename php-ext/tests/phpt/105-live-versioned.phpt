--TEST--
Live: getWithVersion, replaceWithVersion and removeWithVersion fail on a stale version and keep the expiry
--SKIPIF--
<?php if (!getenv("INFINISPAN_LIVE")) die("skip set INFINISPAN_LIVE=1 with a server running"); ?>
--FILE--
<?php
require __DIR__ . '/live.inc';
$cache = live_client()->cache('default');
$key = 'php-versioned-' . bin2hex(random_bytes(4));

var_dump($cache->getWithVersion($key));

$cache->put($key, '41', 120);
$entry = $cache->getWithVersion($key);
var_dump($entry['value'], is_int($entry['version']), $entry['ttl'] > 100 && $entry['ttl'] <= 120);

// Someone else writes in between: the stale version must lose.
$cache->put($key, 'other', 120);
var_dump($cache->replaceWithVersion($key, '42', $entry['version'], $entry['ttl']));

$fresh = $cache->getWithVersion($key);
var_dump($cache->replaceWithVersion($key, '42', $fresh['version'], $fresh['ttl']));
$after = $cache->getWithVersion($key);
var_dump($after['value'], $after['ttl'] > 100);

var_dump($cache->removeWithVersion($key, $fresh['version']));
var_dump($cache->removeWithVersion($key, $after['version']));
var_dump($cache->get($key));

$cache->put($key, 'immortal');
var_dump($cache->getWithVersion($key)['ttl']);
$cache->remove($key);
?>
--EXPECT--
NULL
string(2) "41"
bool(true)
bool(true)
bool(false)
bool(true)
string(2) "42"
bool(true)
bool(false)
bool(true)
NULL
int(0)
