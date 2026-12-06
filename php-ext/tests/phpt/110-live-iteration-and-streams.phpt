--TEST--
Live: iterating a cache and streaming a large value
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

$chunks = (function () { for ($i = 0; $i < 40; $i++) { yield str_repeat(chr(65 + $i % 26), 10000); } })();
$cache->putStream('big', $chunks, 120);
var_dump(strlen($cache->get('big')));
$total = 0; $calls = 0;
var_dump($cache->getStream('big', function (string $chunk) use (&$total, &$calls) { $total += strlen($chunk); $calls++; }, 50000));
var_dump($total, $calls > 1);
var_dump($cache->getStream('missing', fn ($chunk) => print("never\n")));

try {
    $cache->getStream('big', function ($chunk) { throw new RuntimeException('enough'); });
} catch (RuntimeException $e) { echo "caught: ", $e->getMessage(), "\n"; }
$cache->putStream('small', ['ab', 'cd']);
var_dump($cache->get('small'));

$failing = (function () { yield 'partial'; throw new RuntimeException('source failed'); })();
try { $cache->putStream('broken', $failing); } catch (RuntimeException $e) { echo "caught: ", $e->getMessage(), "\n"; }
var_dump($cache->get('broken'));
try { $cache->putStream('typed', [1]); } catch (ValueError $e) { echo "ValueError: ", $e->getMessage(), "\n"; }
var_dump($cache->get('typed'), $cache->get('small'));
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
int(400000)
bool(true)
int(400000)
bool(true)
bool(false)
caught: enough
string(4) "abcd"
caught: source failed
NULL
ValueError: every chunk must be a string
NULL
string(4) "abcd"
