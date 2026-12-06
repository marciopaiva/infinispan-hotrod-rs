--TEST--
Live: administration, size, ping, stats, metadata and statistics
--SKIPIF--
<?php if (!getenv("INFINISPAN_LIVE")) die("skip set INFINISPAN_LIVE=1 with a server running"); ?>
--FILE--
<?php
require __DIR__ . '/live.inc';
$client = live_client();
$admin = $client->admin();
$name = 'php-admin-' . bin2hex(random_bytes(4));
$definition = '<local-cache><encoding media-type="application/octet-stream"/></local-cache>';

try { $admin->createCache($name); } catch (ValueError $e) { echo "ValueError: ", $e->getMessage(), "\n"; }
try { $admin->createCache($name, template: 'x', configuration: $definition); } catch (ValueError $e) { echo "ValueError\n"; }

$admin->createCache($name, configuration: $definition, volatile: true);
var_dump(in_array($name, $admin->cacheNames(), true));
$admin->getOrCreateCache($name, configuration: $definition, volatile: true);
try { $admin->createCache($name, configuration: $definition, volatile: true); echo "no error\n"; }
catch (Infinispan\Exception $e) { echo "exists: ", get_class($e), "\n"; }

$cache = $client->cache($name);
$cache->ping();
var_dump($cache->size());
$cache->put('a', '1', 120);
$cache->put('b', '2');
var_dump($cache->size());

$meta = $cache->getWithMetadata('a');
var_dump($meta['value'], is_int($meta['version']), $meta['lifespan'], $meta['max_idle']);
var_dump(abs($meta['created'] - time()) < 60);
var_dump($cache->getWithMetadata('b')['lifespan'], $cache->getWithMetadata('missing'));

$stats = $cache->stats();
var_dump(isset($stats['currentNumberOfEntries']) || isset($stats['approximateEntries']), is_string(reset($stats)));

$cache->get('a'); $cache->get('missing');
$client_stats = $cache->clientStatistics();
var_dump($client_stats['hits'] >= 1, $client_stats['misses'] >= 1, $client_stats['stores'] >= 2, is_float($client_stats['average_read_ms']));

$pools = $client->poolStatistics();
var_dump(count($pools) >= 1, array_keys($pools[0]));

$admin->removeCache($name);
var_dump(in_array($name, $admin->cacheNames(), true));
?>
--EXPECT--
ValueError: pass exactly one of `template` and `configuration`
ValueError
bool(true)
exists: Infinispan\ServerException
int(0)
int(2)
string(1) "1"
bool(true)
int(120)
NULL
bool(true)
NULL
NULL
bool(true)
bool(true)
bool(true)
bool(true)
bool(true)
bool(true)
bool(true)
array(5) {
  [0]=>
  string(7) "address"
  [1]=>
  string(5) "cache"
  [2]=>
  string(4) "idle"
  [3]=>
  string(11) "checked_out"
  [4]=>
  string(3) "max"
}
bool(false)
