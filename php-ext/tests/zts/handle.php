<?php
// One request on a thread-safe PHP: a put, a get and a remove, then,
// with `?wait=N`, a wait of N seconds for a listener event that never
// comes. Answers with what the thread holds and when the request ran,
// so run.sh can check that threads do not queue behind each other.
function respond(): void
{
    $result = ['ok' => false, 'start' => microtime(true)];
    try {
        $client = new Infinispan\Client([
            'servers' => [getenv('INFINISPAN_ADDR') ?: '127.0.0.1:11222'],
            'username' => getenv('INFINISPAN_USER') ?: 'testuser',
            'password' => getenv('INFINISPAN_PASS') ?: 'testpass',
            'timeout' => 5,
        ]);
        $cache = $client->cache('default');
        $key = 'zts-' . bin2hex(random_bytes(8));
        $value = random_bytes(64) . "\0binary";
        $cache->put($key, $value, 60);
        $result['ok'] = $cache->get($key) === $value;
        $cache->remove($key);
        $wait = (float) ($_GET['wait'] ?? 0);
        if ($wait > 0) {
            // Only expirations, which no request here causes, so `next`
            // waits the whole time on this thread's runtime.
            $listener = $cache->listen(['expired']);
            $result['event'] = $listener->next($wait) !== null;
            $listener->close();
        }
    } catch (Infinispan\Exception $e) {
        $result['error'] = get_class($e) . ': ' . $e->getMessage();
    }
    $result['end'] = microtime(true);
    header('Content-Type: application/json');
    echo json_encode($result + infinispan_process_info()), "\n";
}
