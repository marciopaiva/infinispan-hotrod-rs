<?php
// One FPM request: a put and a get through the extension, then what the
// process holds. Run many times across a pool to check the runtime and
// persistent-client rules from ADR 0031.
$result = ['ok' => false];
try {
    $client = new Infinispan\Client([
        'servers' => [getenv('INFINISPAN_ADDR') ?: '127.0.0.1:11222'],
        'username' => getenv('INFINISPAN_USER') ?: 'testuser',
        'password' => getenv('INFINISPAN_PASS') ?: 'testpass',
        'timeout' => 2,
    ]);
    $cache = $client->cache('default');
    $key = 'spike-' . getmypid() . '-' . bin2hex(random_bytes(4));
    $value = random_bytes(64) . "\0binary";
    $cache->put($key, $value, 60);
    $result['ok'] = $cache->get($key) === $value;
    $cache->remove($key);
    $result['removed'] = $cache->get($key) === null;
} catch (Infinispan\Exception $e) {
    $result['error'] = get_class($e) . ': ' . $e->getMessage();
}
header('Content-Type: application/json');
echo json_encode($result + infinispan_process_info()), "\n";
