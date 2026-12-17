--TEST--
Bad options throw ValueError before any connection is tried
--FILE--
<?php
$cases = [
    ['servers' => []],
    ['servers' => [42]],
    ['username' => 'only-user'],
    ['username' => 'u', 'password' => 'p', 'sasl_mechanism' => 'GSSAPI'],
    ['username' => 'u', 'password' => 'p', 'sasl_mechanism' => 'EXTERNAL'],
    ['oauth_token' => 't', 'sasl_mechanism' => 'EXTERNAL'],
    ['servers' => '127.0.0.1:1', 'sasl_mechanism' => 'EXTERNAL'],
    ['servers' => '127.0.0.1:1', 'tls' => true, 'sasl_mechanism' => 'external'],
    ['timeout' => 0],
    ['timeout' => 'soon'],
    ['max_retries' => -1],
    ['tls' => 'yes'],
    ['tls' => ['ca_file' => '/no/such/file.pem']],
    ['tls' => ['cert_file' => __FILE__]],
    ['tls' => ['nope' => 1]],
    ['sever' => 'typo:11222'],
    ['servers' => '127.0.0.1:1', 'oauth_token' => 't', 'username' => 'u', 'password' => 'p'],
    ['servers' => '127.0.0.1:1', 'clusters' => 'backup'],
    ['servers' => '127.0.0.1:1', 'clusters' => ['backup' => []]],
    ['servers' => '127.0.0.1:1', 'server_failure_timeout' => -1],
    ['servers' => '127.0.0.1:1', 'intelligence' => 'smart'],
    ['servers' => '127.0.0.1:1', 'intelligence' => 1],
];
foreach ($cases as $options) {
    try {
        new Infinispan\Client($options);
        echo "no error\n";
    } catch (ValueError $e) {
        echo $e->getMessage(), "\n";
    }
}
var_dump(infinispan_process_info()['connects']);
?>
--EXPECTF--
option `servers` must name at least one server
option `servers` must contain only strings
options `username` and `password` must be given together
option `sasl_mechanism`: `GSSAPI` is not one of PLAIN, SCRAM-SHA-256, SCRAM-SHA-512, DIGEST-SHA-256 or EXTERNAL
option `sasl_mechanism`: EXTERNAL takes the user from the client certificate, so it cannot be combined with `username`, `password` or `oauth_token`
option `sasl_mechanism`: EXTERNAL takes the user from the client certificate, so it cannot be combined with `username`, `password` or `oauth_token`
option `sasl_mechanism`: EXTERNAL needs a client certificate: give `tls.cert_file` and `tls.key_file`
option `sasl_mechanism`: EXTERNAL needs a client certificate: give `tls.cert_file` and `tls.key_file`
option `timeout` must be a positive number of seconds
option `timeout` must be a positive number of seconds
option `max_retries` must be a non-negative int
option `tls` must be a bool or an array
option `tls.ca_file`: cannot read `/no/such/file.pem`: %s
options `tls.cert_file` and `tls.key_file` must be given together
unknown option `tls.nope`
unknown option `sever`
option `oauth_token` cannot be combined with `username` and `password`
option `clusters` must be an array from a cluster name to its servers
option `clusters.backup` must name at least one server
option `server_failure_timeout` must be 0 or a positive number of seconds
option `intelligence`: `smart` is not one of basic or hash_distribution_aware
option `intelligence` must be a string
int(0)
