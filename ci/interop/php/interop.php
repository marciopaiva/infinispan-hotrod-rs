<?php
// The PHP side of the interop tests (docs/adr/0044-php-protostream.md),
// with messages encoded by google/protobuf:
//
//   php interop.php read    read and query what Java wrote (Main.JAVA_ENTRIES)
//   php interop.php write   write what Java reads and queries (Main.PHP_ENTRIES)
//
// Exits 1 on any mismatch. Needs the infinispan extension and
// `composer install` in this directory.

declare(strict_types=1);

require __DIR__ . '/vendor/autoload.php';

use Google\Protobuf\DescriptorPool;
use Google\Protobuf\Internal\Message;
use Infinispan\ProtoStream as P;
use Interop\Product;
use Interop\Tagged;

/**
 * The full Protobuf name of a generated class, from its descriptor. The
 * pool knows a class once its first instance has loaded its metadata.
 */
function type_name(string $class): string
{
    new $class();
    return DescriptorPool::getGeneratedPool()->getDescriptorByClassName($class)->getFullName();
}

function product(string $name, int $price): Product
{
    return (new Product())->setName($name)->setPrice($price);
}

function decode(string $class, string $bytes): Message
{
    $message = new $class();
    $message->mergeFromString($bytes);
    return $message;
}

$failures = 0;
function check(string $what, bool $ok): void
{
    global $failures;
    echo $ok ? 'ok   ' : 'FAIL ', $what, "\n";
    $failures += $ok ? 0 : 1;
}

[$host, $port] = explode(':', getenv('INFINISPAN_ADDR') ?: '127.0.0.1:11222');
$client = new Infinispan\Client([
    'servers' => "$host:$port",
    'username' => getenv('INFINISPAN_USER') ?: 'testuser',
    'password' => getenv('INFINISPAN_PASS') ?: 'testpass',
    'intelligence' => 'basic',
]);
$cache = $client->cache('interop');

switch ($argv[1] ?? '') {
    case 'read':
        $read = function (string $key, string $class) use ($cache): ?Message {
            $stored = $cache->get($key);
            if ($stored === null) {
                return null;
            }
            $u = P::unwrap($stored);
            return decode($class, $u['message']);
        };
        $p = $read(P::wrapString('java-product'), Product::class);
        check('get String java-product', $p?->getName() === 'from-java' && $p->getPrice() === 11);
        $p = $read(P::wrapInt32(42), Product::class);
        check('get Integer 42', $p?->getName() === 'java-int-key' && $p->getPrice() === 12);
        $p = $read(P::wrapInt64(4_200_000_000), Product::class);
        check('get Long 4200000000', $p?->getName() === 'java-long-key' && $p->getPrice() === 13);
        $tagged = P::unwrap($cache->get(P::wrapString('java-tagged')) ?? '');
        check('get a type written by id', $tagged['type_id'] === 100001
            && decode(Tagged::class, $tagged['message'])->getLabel() === 'java-type-id');
        check('Integer 42 is not Long 42', $cache->get(P::wrapInt64(42)) === null);

        $result = $cache->query(
            "FROM interop.Product WHERE name LIKE 'java-%' OR name = 'from-java' ORDER BY price"
        );
        $names = array_map(fn ($row) => decode(Product::class, $row)->getName(), $result['rows']);
        check('query = ' . implode(', ', $names), $names === ['from-java', 'java-int-key', 'java-long-key']);
        break;

    case 'write':
        $name = type_name(Product::class);
        $cache->put(P::wrapString('php-product'), P::wrapMessage($name, product('from-php', 31)->serializeToString()));
        $cache->put(P::wrapInt32(44), P::wrapMessage($name, product('php-int-key', 32)->serializeToString()));
        $cache->put(P::wrapInt64(4_400_000_000), P::wrapMessage($name, product('php-long-key', 33)->serializeToString()));
        $cache->put(
            P::wrapString('php-tagged'),
            P::wrapMessageWithId(100001, (new Tagged())->setLabel('php-type-id')->serializeToString()),
        );
        echo "php wrote 4 entries\n";
        break;

    default:
        fwrite(STDERR, "usage: php interop.php read|write\n");
        exit(2);
}
exit($failures > 0 ? 1 : 0);
