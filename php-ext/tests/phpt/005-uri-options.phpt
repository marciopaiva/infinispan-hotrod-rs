--TEST--
The uri option: malformed URIs and settings given both ways throw ValueError
--FILE--
<?php
$cases = [
    ['uri' => 'http://cache'],
    ['uri' => 'hotrod://cache?tcp_no_delay=true'],
    ['uri' => 'hotrods://cache?verify_hostname=false'],
    ['uri' => 'hotrod://app:S3cr3t@cache:x'],
    ['uri' => 'hotrods://cache?trust_ca=/no/such/file.pem'],
    ['uri' => 'hotrods://cache?sasl_mechanism=EXTERNAL'],
    ['uri' => 42],
    ['uri' => 'hotrod://cache', 'servers' => 'other:11222'],
    ['uri' => 'hotrod://cache', 'tls' => true],
    ['uri' => 'hotrod://app:S3cr3t@cache', 'username' => 'u', 'password' => 'p'],
    ['uri' => 'hotrod://cache?token=t', 'oauth_token' => 't'],
    ['uri' => 'hotrod://cache?socket_timeout=1000', 'timeout' => 2],
    ['uri' => 'hotrod://cache?max_retries=1', 'max_retries' => 2],
    ['uri' => 'hotrod://cache?client_intelligence=BASIC', 'intelligence' => 'basic'],
];
foreach ($cases as $options) {
    try {
        new Infinispan\Client($options);
        echo "no error\n";
    } catch (ValueError $e) {
        $message = $e->getMessage();
        echo str_contains($message, 'S3cr3t') ? "LEAKED THE PASSWORD\n" : "$message\n";
    }
}
var_dump(infinispan_process_info()['connects']);
?>
--EXPECTF--
option `uri`: invalid Hot Rod URI: the scheme must be hotrod or hotrods
option `uri`: invalid Hot Rod URI: unknown query parameter `tcp_no_delay`
option `uri`: invalid Hot Rod URI: verify_hostname=false is not supported: certificate verification cannot be turned off
option `uri`: invalid Hot Rod URI: `x` in `cache:x` is not a port
option `uri`: io error: cannot read `/no/such/file.pem`, named in the Hot Rod URI: %s
option `uri`: invalid Hot Rod URI: EXTERNAL needs a client certificate: give client_cert and client_key
option `uri` must be a string
option `servers` cannot be combined with `uri`, which names the servers
option `tls` cannot be combined with `uri`, which decides TLS with its scheme
option `username` cannot be combined with `uri`, which carries credentials
option `oauth_token` cannot be combined with `uri`, which carries credentials
option `timeout` cannot be combined with `uri`, which sets the timeout
option `max_retries` cannot be combined with `uri`, which sets max_retries
option `intelligence` cannot be combined with `uri`, which sets client_intelligence
int(0)
