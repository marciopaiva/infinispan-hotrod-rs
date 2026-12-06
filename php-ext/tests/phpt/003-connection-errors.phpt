--TEST--
Unreachable or unresolvable servers throw ConnectionException
--FILE--
<?php
foreach (['127.0.0.1:1', 'no-such-host.invalid:11222'] as $server) {
    try {
        new Infinispan\Client(['servers' => $server, 'timeout' => 2]);
    } catch (Infinispan\Exception $e) {
        echo get_class($e), "\n";
    }
}
?>
--EXPECT--
Infinispan\ConnectionException
Infinispan\ConnectionException
