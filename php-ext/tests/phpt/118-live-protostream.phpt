--TEST--
Live: entries wrapped with ProtoStream are stored, read back and queried, and query rows hold the entity's own bytes
--SKIPIF--
<?php if (!getenv("INFINISPAN_LIVE")) die("skip set INFINISPAN_LIVE=1 with a server running"); ?>
--FILE--
<?php
use Infinispan\ProtoStream as P;
require __DIR__ . '/live.inc';

// php_ps.Product { name = 1, price = 2 }, encoded by hand so the test
// needs no Protobuf library; the interop job uses google/protobuf.
function product(string $name, int $price): string {
    return "\x0a" . chr(strlen($name)) . $name . "\x10" . chr($price);
}

$client = live_client();
$client->registerProtoSchema('php_ps.proto', "package php_ps;\n"
    . "message Product {\n  optional string name = 1;\n  optional int32 price = 2;\n}\n"
    . "/** @TypeId(100077) */\nmessage Tag {\n  optional string label = 1;\n}\n");
$name = 'php-protostream-' . bin2hex(random_bytes(4));
$client->admin()->createCache($name, configuration: '<local-cache><encoding media-type="application/x-protostream"/></local-cache>', volatile: true);
$cache = $client->cache($name);

$cache->put(P::wrapString('p1'), P::wrapMessage('php_ps.Product', product('pen', 3)));
$cache->put(P::wrapInt32(42), P::wrapMessage('php_ps.Product', product('ink', 30)));
$cache->put(P::wrapString('t1'), P::wrapMessageWithId(100077, "\x0a\x03new"));

$p1 = P::unwrap($cache->get(P::wrapString('p1')));
var_dump($p1['type_name'], $p1['message'] === product('pen', 3));
var_dump(P::unwrap($cache->get(P::wrapInt32(42)))['message'] === product('ink', 30));
// An int64 42 is another key.
var_dump($cache->get(P::wrapInt64(42)));
var_dump(P::unwrap($cache->get(P::wrapString('t1')))['type_id']);

// Whole entities come back as their own Protobuf bytes.
$result = $cache->query('FROM php_ps.Product WHERE price > :min ORDER BY price', ['min' => 1]);
var_dump($result['rows'] === [product('pen', 3), product('ink', 30)], $result['hit_count']);
var_dump($cache->query('SELECT name, price FROM php_ps.Product WHERE price = 30')['rows']);
$client->admin()->removeCache($name);
?>
--EXPECT--
string(14) "php_ps.Product"
bool(true)
bool(true)
NULL
int(100077)
bool(true)
int(2)
array(1) {
  [0]=>
  array(2) {
    [0]=>
    string(3) "ink"
    [1]=>
    int(30)
  }
}
