--TEST--
Live: wrong credentials throw AuthenticationException; equal options share one persistent client
--SKIPIF--
<?php if (!getenv("INFINISPAN_LIVE")) die("skip set INFINISPAN_LIVE=1 with a server running"); ?>
--FILE--
<?php
require __DIR__ . '/live.inc';
try {
    live_client(['password' => 'wrong-password']);
} catch (Infinispan\AuthenticationException $e) {
    echo get_class($e), "\n";
}
try {
    live_client(['password' => 'wrong-password', 'sasl_mechanism' => 'SCRAM-SHA-256']);
} catch (Infinispan\AuthenticationException $e) {
    echo get_class($e), " with SCRAM-SHA-256\n";
}
$scram256 = live_client(['sasl_mechanism' => 'SCRAM-SHA-256'])->cache('default');
$scram256->put('php-scram-256', 'two');
var_dump($scram256->remove('php-scram-256'));
$before = infinispan_process_info()['connects'];
$a = live_client();
$b = live_client();
$a->cache('default')->put('php-persist', 'one');
var_dump($b->cache('default')->get('php-persist'));
var_dump(infinispan_process_info()['connects'] - $before);
var_dump(infinispan_process_info()['runtime_pid'] === getmypid());
?>
--EXPECT--
Infinispan\AuthenticationException
Infinispan\AuthenticationException with SCRAM-SHA-256
bool(true)
string(3) "one"
int(1)
bool(true)
