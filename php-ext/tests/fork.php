<?php
// CLI: a runtime and a client exist, then the process forks. The child
// must build its own runtime and client, and the parent must keep working.
function client(): Infinispan\Cache {
    return (new Infinispan\Client([
        'servers' => [getenv('INFINISPAN_ADDR') ?: '127.0.0.1:11222'],
        'username' => getenv('INFINISPAN_USER') ?: 'testuser',
        'password' => getenv('INFINISPAN_PASS') ?: 'testpass',
        'timeout' => 2,
    ]))->cache('default');
}
function check(bool $ok, string $what): void {
    echo ($ok ? 'ok   ' : 'FAIL ') . $what . "\n";
    if (!$ok) exit(1);
}

$cache = client();
$cache->put('fork-parent', 'before');
$before = infinispan_process_info();
check($before['connects'] === 1, 'parent connected once');

$pid = pcntl_fork();
if ($pid === 0) {
    $cache = client();
    $cache->put('fork-child', 'child');
    $info = infinispan_process_info();
    $ok = $cache->get('fork-child') === 'child'
        && $info['runtime_pid'] === getmypid()
        && $info['connects'] === 1;
    exit($ok ? 0 : 2);
}
pcntl_waitpid($pid, $status);
check(pcntl_wexitstatus($status) === 0, 'child rebuilt its runtime and client, and used them');

check($cache->get('fork-parent') === 'before', 'parent still works after the fork');
check($cache->get('fork-child') === 'child', 'parent sees what the child wrote');
$after = infinispan_process_info();
check($after['runtime_pid'] === getmypid() && $after['connects'] === 1, 'parent kept its own runtime and client');

// A continuous query opened before a fork belongs to the parent: the
// child can neither read it nor unregister it, and the parent goes on
// receiving its events.
$client = new Infinispan\Client([
    'servers' => [getenv('INFINISPAN_ADDR') ?: '127.0.0.1:11222'],
    'username' => getenv('INFINISPAN_USER') ?: 'testuser',
    'password' => getenv('INFINISPAN_PASS') ?: 'testpass',
    'timeout' => 2,
]);
$client->registerProtoSchema('php_fork.proto', "package php_fork;\nmessage Item {\n  optional int32 n = 1;\n}\n");
$name = 'php-fork-continuous-query';
$client->admin()->createCache($name, configuration: '<local-cache><encoding media-type="application/x-protostream"/></local-cache>', volatile: true);
$items = $client->cache($name);
$events = $items->continuousQuery('FROM php_fork.Item WHERE n > 0');

$pid = pcntl_fork();
if ($pid === 0) {
    try {
        $events->next(0.1);
        exit(3);
    } catch (Infinispan\ConnectionException $e) {
        exit(str_contains($e->getMessage(), 'another process') ? 0 : 4);
    }
}
pcntl_waitpid($pid, $status);
check(pcntl_wexitstatus($status) === 0, "the child cannot read the parent's continuous query");

$items->put(Infinispan\ProtoStream::wrapString('one'), Infinispan\ProtoStream::wrapMessage('php_fork.Item', "\x08\x01"));
$event = $events->next(10.0);
check($event !== null && $event['type'] === 'joining', 'the parent still receives its continuous query events');
$events->close();
$client->admin()->removeCache($name);
