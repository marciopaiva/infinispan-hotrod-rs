--TEST--
Live: iterating a cache
--SKIPIF--
<?php if (!getenv("INFINISPAN_LIVE")) die("skip set INFINISPAN_LIVE=1 with a server running"); ?>
--FILE--
<?php
require __DIR__ . '/live.inc';
$client = live_client();
$name = 'php-iter-' . bin2hex(random_bytes(4));
$client->admin()->createCache($name, configuration: '<local-cache><encoding media-type="application/octet-stream"/></local-cache>', volatile: true);
$cache = $client->cache($name);
try { $cache->iterate(0); } catch (ValueError $e) { echo "ValueError\n"; }

for ($i = 0; $i < 25; $i++) { $cache->put("k$i", "v$i"); }
$seen = iterator_to_array($cache->iterate(batch: 7));
ksort($seen, SORT_NATURAL);
var_dump(count($seen), $seen['k0'], $seen['k24']);
$iterator = $cache->iterate();
var_dump(iterator_count($iterator), iterator_count($iterator));
$cache->clear();
var_dump(iterator_to_array($cache->iterate()));

$client->admin()->removeCache($name);
?>
--EXPECT--
ValueError
int(25)
string(2) "v0"
string(3) "v24"
int(25)
int(25)
array(0) {
}
