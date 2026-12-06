--TEST--
Live: schema registration, queries, statements and server tasks
--SKIPIF--
<?php if (!getenv("INFINISPAN_LIVE")) die("skip set INFINISPAN_LIVE=1 with a server running"); ?>
--FILE--
<?php
require __DIR__ . '/live.inc';
$client = live_client();
$client->registerProtoSchema('php_live_test.proto', "package php_live_test;\nmessage Widget {\n   optional string name = 1;\n}\n");
// A cache of its own: the default cache holds other tests' values,
// which are not Protobuf, and a query reads every entry.
$name = 'php-query-' . bin2hex(random_bytes(4));
$client->admin()->createCache($name, configuration: '<local-cache><encoding media-type="application/x-protostream"/></local-cache>', volatile: true);
$cache = $client->cache($name);

$result = $cache->query('FROM php_live_test.Widget WHERE name = :name', ['name' => 'x'], offset: 0, limit: 10);
var_dump($result['hit_count'], $result['hit_count_exact'], $result['rows']);
var_dump($cache->query('SELECT name FROM php_live_test.Widget')['rows']);
try { $cache->query('FROM php_live_test.Widget', ['name' => [1]]); } catch (ValueError $e) { echo "ValueError: ", $e->getMessage(), "\n"; }
try { $cache->query('FROM no.Such'); } catch (Infinispan\ServerException $e) { echo "ServerException\n"; }
var_dump($cache->executeStatement('DELETE FROM php_live_test.Widget WHERE name = :name', ['name' => 'x']));

$client->admin()->removeCache($name);

$tasks = $client->cache('');
$names = json_decode($tasks->execute('@@cache@names'), true);
var_dump(in_array('transactional-test', $names, true));
try { $tasks->execute('no-such-task'); } catch (Infinispan\ServerException $e) { echo "ServerException\n"; }
try { $tasks->execute('@@cache@names', ['a' => 1]); } catch (ValueError $e) { echo "ValueError: ", $e->getMessage(), "\n"; }
?>
--EXPECT--
int(0)
bool(true)
array(0) {
}
array(0) {
}
ValueError: query parameter `name` must be a scalar or null
ServerException
int(0)
bool(true)
ServerException
ValueError: every task parameter must be a string
