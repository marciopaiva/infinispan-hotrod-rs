--TEST--
Live: putMultiple and getMultiple keep keys that are not valid UTF-8 (#210)
--SKIPIF--
<?php if (!getenv("INFINISPAN_LIVE")) die("skip set INFINISPAN_LIVE=1 with a server running"); ?>
--FILE--
<?php
require __DIR__ . '/live.inc';
$cache = live_client()->cache('default');
$prefix = 'php-bytes-' . bin2hex(random_bytes(4)) . '-';
$bytes = $prefix . "\xff\xfe";
$cache->putMultiple([$bytes => 'bytes', $prefix . 'plain' => 'text']);
// Stored under exactly those bytes, not with the bytes replaced.
var_dump($cache->get($bytes));
var_dump($cache->get($prefix . "\u{FFFD}\u{FFFD}"));
$found = $cache->getMultiple([$bytes, $prefix . 'plain', $prefix . "\x80missing"]);
var_dump($found[$bytes], $found[$prefix . 'plain'], $found[$prefix . "\x80missing"]);
var_dump(array_keys($found) === [$bytes, $prefix . 'plain', $prefix . "\x80missing"]);
$cache->remove($bytes);
$cache->remove($prefix . 'plain');
?>
--EXPECT--
string(5) "bytes"
NULL
string(5) "bytes"
string(4) "text"
NULL
bool(true)
