--TEST--
Live: a near cache sees writes from another process made while it was idle
--SKIPIF--
<?php if (!getenv("INFINISPAN_LIVE")) die("skip set INFINISPAN_LIVE=1 with a server running"); ?>
<?php if (!function_exists('pcntl_fork')) die("skip needs pcntl"); ?>
--FILE--
<?php
require __DIR__ . '/live.inc';
$client = live_client();
$name = 'php-near-' . bin2hex(random_bytes(4));
$client->admin()->createCache($name, configuration: '<local-cache><encoding media-type="application/octet-stream"/></local-cache>', volatile: true);
try { $client->nearCache($name, size: 0); } catch (ValueError $e) { echo "ValueError: ", $e->getMessage(), "\n"; }

// Writes from another process, while this one makes no Infinispan call:
// the case of an idle PHP-FPM worker.
function elsewhere(string $name, callable $write): void {
    $pid = pcntl_fork();
    if ($pid === 0) {
        $write(live_client()->cache($name));
        exit(0);
    }
    pcntl_waitpid($pid, $status);
}

$near = $client->nearCache($name, size: 100);
var_dump($near->getName());
$near->put('k', 'v1');
var_dump($near->get('k'), $near->get('k'));
$stats = $near->statistics();
var_dump($stats['hits'], $stats['misses']);

elsewhere($name, fn ($cache) => $cache->put('k', 'v2'));
usleep(500000);
var_dump($near->get('k'));

var_dump($near->get('k'));
elsewhere($name, fn ($cache) => $cache->remove('k'));
sleep(2);
var_dump($near->get('k'));

$near->put('k', 'v3');
var_dump($near->get('k'), $near->get('k'));
elsewhere($name, fn ($cache) => $cache->put('k', 'v4', 60));
sleep(2);
var_dump($near->get('k'));

// Another handle with the same options shares the store.
$same = $client->nearCache($name, size: 100);
var_dump($same->get('k'), $same->statistics()['hits'] > $stats['hits']);
var_dump($same->statistics()['invalidations'] >= 3);
var_dump($near->remove('k'), $near->get('k'));
$near->clear();
$client->admin()->removeCache($name);
?>
--EXPECTF--
ValueError: `size` must be a positive number of entries
string(%d) "%s"
string(2) "v1"
string(2) "v1"
int(1)
int(1)
string(2) "v2"
string(2) "v2"
NULL
string(2) "v3"
string(2) "v3"
string(2) "v4"
string(2) "v4"
bool(true)
bool(true)
bool(true)
NULL
