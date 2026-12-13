--TEST--
Live: a continuous query reports entries joining, changing and leaving its results, with parameters, the current state and projections
--SKIPIF--
<?php if (!getenv("INFINISPAN_LIVE")) die("skip set INFINISPAN_LIVE=1 with a server running"); ?>
--FILE--
<?php
use Infinispan\ProtoStream as P;
require __DIR__ . '/live.inc';

// php_cq.Product { name = 1, price = 2 }, encoded by hand as in 118.
function product(string $name, int $price): string {
    return "\x0a" . chr(strlen($name)) . $name . "\x10" . chr($price);
}

function show(?array $event): void {
    if ($event === null) {
        echo "none\n";
        return;
    }
    $key = P::unwrap($event['key'])['value'];
    if ($event['columns'] !== null) {
        echo $event['type'], ' ', $key, ' ', json_encode($event['columns']), "\n";
    } else {
        echo $event['type'], ' ', $key, ' ', bin2hex($event['value'] ?? ''), "\n";
    }
}

$client = live_client();
$client->registerProtoSchema('php_cq.proto', "package php_cq;\n"
    . "message Product {\n  optional string name = 1;\n  optional int32 price = 2;\n}\n");
$name = 'php-continuous-query-' . bin2hex(random_bytes(4));
$client->admin()->createCache($name, configuration: '<local-cache><encoding media-type="application/x-protostream"/></local-cache>', volatile: true);
$cache = $client->cache($name);
$put = fn(string $key, string $n, int $price) =>
    $cache->put(P::wrapString($key), P::wrapMessage('php_cq.Product', product($n, $price)));

$put('before', 'old', 50);
$events = $cache->continuousQuery('FROM php_cq.Product WHERE price > :min', ['min' => 10]);
$put('cheap', 'cheap', 5);
$put('b', 'dear', 20);
$put('b', 'dearer', 30);
$put('b', 'cheap', 1);
$put('c', 'gone', 99);
$cache->remove(P::wrapString('c'));
for ($i = 0; $i < 5; $i++) {
    show($events->next(10.0));
}
show($events->next(0.5));
var_dump(bin2hex(product('dear', 20)));
$events->close();

// The current state first, and a projection in place of the value.
$events = $cache->continuousQuery('SELECT name, price FROM php_cq.Product WHERE price > 10', existing: true);
show($events->next(10.0));
$put('d', 'new', 60);
show($events->next(10.0));
$events->close();

try {
    $events->next();
} catch (Infinispan\ConnectionException $e) {
    echo get_class($e), ': ', $e->getMessage(), "\n";
}
$client->admin()->removeCache($name);
?>
--EXPECT--
joining b 0a04646561721014
updated b 0a06646561726572101e
leaving b 0a06646561726572101e
joining c 0a04676f6e651063
leaving c 0a04676f6e651063
none
string(16) "0a04646561721014"
joining before ["old",50]
joining d ["new",60]
Infinispan\ConnectionException: the listener is closed
