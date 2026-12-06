--TEST--
Live: putIfAbsent and replace are conditional, and a TTL expires the value
--SKIPIF--
<?php if (!getenv("INFINISPAN_LIVE")) die("skip set INFINISPAN_LIVE=1 with a server running"); ?>
--FILE--
<?php
require __DIR__ . '/live.inc';
$cache = live_client()->cache('default');
$key = 'php-cond-' . bin2hex(random_bytes(4));
var_dump($cache->replace($key, 'x'));
var_dump($cache->putIfAbsent($key, 'first'));
var_dump($cache->putIfAbsent($key, 'second'));
var_dump($cache->get($key));
var_dump($cache->replace($key, 'third'));
var_dump($cache->get($key));

$cache->put($key, 'short-lived', 1);
var_dump($cache->get($key));
sleep(2);
var_dump($cache->get($key));

try { $cache->put($key, 'x', -1); } catch (ValueError $e) { echo $e->getMessage(), "\n"; }
?>
--EXPECT--
bool(false)
bool(true)
bool(false)
string(5) "first"
bool(true)
string(5) "third"
string(11) "short-lived"
NULL
`ttl` must be 0 or a positive number of seconds
