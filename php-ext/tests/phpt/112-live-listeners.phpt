--TEST--
Live: cache and counter listeners, filters, timeouts and closing
--SKIPIF--
<?php if (!getenv("INFINISPAN_LIVE")) die("skip set INFINISPAN_LIVE=1 with a server running"); ?>
--FILE--
<?php
require __DIR__ . '/live.inc';
$client = live_client();
$name = 'php-listen-' . bin2hex(random_bytes(4));
$client->admin()->createCache($name, configuration: '<local-cache><encoding media-type="application/octet-stream"/></local-cache>', volatile: true);
$cache = $client->cache($name);
$cache->put('before', 'x');

foreach ([fn () => $cache->listen(events: []), fn () => $cache->listen(events: ['changed'])] as $bad) {
    try { $bad(); } catch (ValueError $e) { echo "ValueError: ", $e->getMessage(), "\n"; }
}

$all = $cache->listen();
$removals = $cache->listen(events: ['removed']);
$replay = $cache->listen(existing: true);
try { $all->next(timeout: -1); } catch (ValueError $e) { echo "ValueError\n"; }
var_dump($all->next(timeout: 0.2));

$cache->put('k', 'v1');
$cache->put('k', 'v2');
$cache->remove('k');
for ($i = 0; $i < 3; $i++) {
    $event = $all->next(timeout: 5);
    echo $event['type'], ' ', $event['key'], ' ', is_int($event['version']) ? 'version' : var_export($event['version'], true), ' ', var_export($event['retried'], true), "\n";
}
$event = $removals->next(timeout: 5);
echo "filtered: ", $event['type'], ' ', $event['key'], "\n";
$event = $replay->next(timeout: 5);
echo "existing: ", $event['type'], ' ', $event['key'], "\n";

$all->close();
$all->close();
try { $all->next(); } catch (Infinispan\ConnectionException $e) { echo get_class($e), ": ", $e->getMessage(), "\n"; }

$counters = $client->counters();
$counter = "php-listen-$name";
$counters->defineStrong($counter, initial: 0);
$changes = $counters->strong($counter)->listen();
$counters->strong($counter)->incrementAndGet();
var_dump($changes->next(timeout: 5));
$changes->close();
$counters->remove($counter);
$client->admin()->removeCache($name);
?>
--EXPECT--
ValueError: `events` must name at least one event
ValueError: `changed` is not one of created, modified, removed or expired
ValueError
NULL
created k version false
modified k version false
removed k NULL false
filtered: removed k
existing: created before
Infinispan\ConnectionException: the listener is closed
array(4) {
  ["old_value"]=>
  int(0)
  ["new_value"]=>
  int(1)
  ["old_state"]=>
  string(5) "valid"
  ["new_state"]=>
  string(5) "valid"
}
