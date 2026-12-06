--TEST--
Live: put, get, remove and containsKey round trip binary values
--SKIPIF--
<?php if (!getenv("INFINISPAN_LIVE")) die("skip set INFINISPAN_LIVE=1 with a server running"); ?>
--FILE--
<?php
require __DIR__ . '/live.inc';
$cache = live_client()->cache('default');
var_dump($cache->getName());
$key = "php-basic-\0" . bin2hex(random_bytes(4));
$value = random_bytes(256) . "\0end";
var_dump($cache->get($key));
$cache->put($key, $value);
var_dump($cache->get($key) === $value);
var_dump($cache->containsKey($key));
var_dump($cache->remove($key));
var_dump($cache->remove($key));
var_dump($cache->containsKey($key));
?>
--EXPECT--
string(7) "default"
NULL
bool(true)
bool(true)
bool(true)
bool(false)
bool(false)
