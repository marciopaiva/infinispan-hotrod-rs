--TEST--
Live: duplicate keys in getMultiple, huge timeouts, and objects a forked child frees
--SKIPIF--
<?php if (!getenv("INFINISPAN_LIVE")) die("skip set INFINISPAN_LIVE=1 with a server running"); ?>
<?php if (!function_exists('pcntl_fork')) die("skip needs pcntl"); ?>
--FILE--
<?php
require __DIR__ . '/live.inc';
$client = live_client();
$name = 'php-fixes-' . bin2hex(random_bytes(4));
$client->admin()->createCache($name, configuration: '<local-cache><encoding media-type="application/octet-stream"/></local-cache>', volatile: true);
$cache = $client->cache($name);

$cache->put('a', '1');
var_dump($cache->getMultiple(['a', 'a', 'missing']));

$listener = $cache->listen();
foreach ([1e20, PHP_FLOAT_MAX, -1.0, NAN] as $timeout) {
    try { $listener->next($timeout); } catch (ValueError $e) { echo "ValueError\n"; }
}

for ($i = 0; $i < 5; $i++) { $cache->put("k$i", "v$i"); }
while ($listener->next(timeout: 0.5) !== null) {}
$iterator = $cache->iterate(batch: 1);
$iterator->rewind();

// The child frees the listener and the iterator it inherited, the way a
// forked worker's shutdown would, and makes them fail first.
$pid = pcntl_fork();
if ($pid === 0) {
    try { $listener->next(0); } catch (Infinispan\ConnectionException $e) {}
    try { $iterator->next(); } catch (Infinispan\ConnectionException $e) {}
    unset($listener, $iterator);
    exit(0);
}
pcntl_waitpid($pid, $status);

$cache->put('after-fork', 'x');
$event = $listener->next(timeout: 5);
echo "parent still hears: ", $event['type'] ?? 'nothing', ' ', $event['key'] ?? '', "\n";
$seen = 0;
for (; $iterator->valid(); $iterator->next()) { $seen++; }
echo "parent still iterates: ", $seen >= 5 ? 'yes' : "no ($seen)", "\n";
$listener->close();

// Closing while an event is still unread on the listener's connection.
$pending = $cache->listen();
$cache->put('pending', 'x');
usleep(300000);
$pending->close();
echo "closed with an event pending\n";
$client->admin()->removeCache($name);
?>
--EXPECT--
array(2) {
  ["a"]=>
  string(1) "1"
  ["missing"]=>
  NULL
}
ValueError
ValueError
ValueError
ValueError
parent still hears: created after-fork
parent still iterates: yes
closed with an event pending
