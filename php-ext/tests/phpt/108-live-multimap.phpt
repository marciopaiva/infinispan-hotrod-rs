--TEST--
Live: multimap values, metadata and removal
--SKIPIF--
<?php if (!getenv("INFINISPAN_LIVE")) die("skip set INFINISPAN_LIVE=1 with a server running"); ?>
--FILE--
<?php
require __DIR__ . '/live.inc';
$multimap = live_client()->multimap('multimap-test');
$key = 'php-mm-' . bin2hex(random_bytes(4));

var_dump($multimap->getName(), $multimap->supportsDuplicates());
var_dump($multimap->get($key), $multimap->getWithMetadata($key));
$multimap->put($key, 'a');
$multimap->put($key, 'b', 120);
$multimap->put($key, 'a');
$values = $multimap->get($key);
sort($values);
var_dump($values);
$meta = $multimap->getWithMetadata($key);
var_dump(count($meta['values']), is_int($meta['version']));
var_dump($multimap->containsKey($key), $multimap->containsValue('b'), $multimap->containsEntry($key, 'b'), $multimap->containsEntry($key, 'z'));
var_dump($multimap->size() >= 2);
var_dump($multimap->removeValue($key, 'a'), $multimap->removeValue($key, 'a'), $multimap->get($key));
var_dump($multimap->remove($key), $multimap->remove($key), $multimap->containsKey($key));
?>
--EXPECT--
string(13) "multimap-test"
bool(false)
array(0) {
}
NULL
array(2) {
  [0]=>
  string(1) "a"
  [1]=>
  string(1) "b"
}
int(2)
bool(true)
bool(true)
bool(true)
bool(true)
bool(false)
bool(true)
bool(true)
bool(false)
array(1) {
  [0]=>
  string(1) "b"
}
bool(true)
bool(false)
bool(false)
