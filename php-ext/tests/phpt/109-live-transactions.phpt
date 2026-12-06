--TEST--
Live: transactions commit, throw, conflict and a leaked handle
--SKIPIF--
<?php if (!getenv("INFINISPAN_LIVE")) die("skip set INFINISPAN_LIVE=1 with a server running"); ?>
--FILE--
<?php
require __DIR__ . '/live.inc';
$client = live_client();
$cache = $client->cache('transactional-test');
$k = 'php-tx-' . bin2hex(random_bytes(4));
$cache->put("$k-a", '1');

var_dump($cache->transaction(function (Infinispan\Transaction $tx) use ($k) {
    $tx->put("$k-b", (string) ((int) $tx->get("$k-a") + 1));
    $tx->remove("$k-a");
    var_dump($tx->get("$k-b"), $tx->get("$k-a"));
}));
var_dump($cache->get("$k-a"), $cache->get("$k-b"));

try {
    $cache->transaction(function (Infinispan\Transaction $tx) use ($k) {
        $tx->put("$k-c", 'never');
        throw new RuntimeException('changed my mind');
    });
} catch (RuntimeException $e) {
    echo "caught: ", $e->getMessage(), "\n";
}
var_dump($cache->get("$k-c"));

// Another client changes a value this transaction read, before it commits.
$other = live_client(['max_retries' => 1])->cache('transactional-test');
var_dump($cache->transaction(function (Infinispan\Transaction $tx) use ($k, $other) {
    $tx->get("$k-b");
    $other->put("$k-b", 'changed');
    $tx->put("$k-b", 'mine');
}));
var_dump($cache->get("$k-b"));

$leaked = null;
$cache->transaction(function (Infinispan\Transaction $tx) use (&$leaked) { $leaked = $tx; });
try { $leaked->put('x', 'y'); } catch (ValueError $e) { echo "ValueError: ", $e->getMessage(), "\n"; }
$cache->remove("$k-b");
?>
--EXPECT--
string(1) "2"
NULL
bool(true)
NULL
string(1) "2"
caught: changed my mind
NULL
bool(false)
string(7) "changed"
ValueError: the transaction is over: use it only inside its callable
