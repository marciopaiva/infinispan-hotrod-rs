--TEST--
Live: a client from a hotrod:// URI, alone and with credentials and a timeout as options (ADR 0037)
--SKIPIF--
<?php if (!getenv("INFINISPAN_LIVE")) die("skip set INFINISPAN_LIVE=1 with a server running"); ?>
--FILE--
<?php
$server = getenv('INFINISPAN_ADDR') ?: '127.0.0.1:11222';
$user = getenv('INFINISPAN_USER') ?: 'testuser';
$pass = getenv('INFINISPAN_PASS') ?: 'testpass';

// Everything in the URI, the password percent-encoded.
$client = new Infinispan\Client([
    'uri' => 'hotrod://' . rawurlencode($user) . ':' . rawurlencode($pass) . "@$server?max_retries=2",
]);
$cache = $client->cache('default');
$key = 'php-uri-' . bin2hex(random_bytes(4));
$cache->put($key, 'from a URI');
var_dump($cache->get($key));

// The hosts in the URI, the credentials and the timeout as options.
$other = new Infinispan\Client([
    'uri' => "hotrod://$server",
    'username' => $user,
    'password' => $pass,
    'timeout' => 3,
]);
var_dump($other->cache('default')->get($key));

// BASIC intelligence, as an option and in the URI (ADR 0042).
$basic = new Infinispan\Client([
    'servers' => $server,
    'username' => $user,
    'password' => $pass,
    'intelligence' => 'basic',
]);
var_dump($basic->cache('default')->get($key));
$fromUri = new Infinispan\Client([
    'uri' => 'hotrod://' . rawurlencode($user) . ':' . rawurlencode($pass) . "@$server?client_intelligence=BASIC",
]);
var_dump($fromUri->cache('default')->get($key));
$cache->remove($key);
?>
--EXPECT--
string(10) "from a URI"
string(10) "from a URI"
string(10) "from a URI"
string(10) "from a URI"
