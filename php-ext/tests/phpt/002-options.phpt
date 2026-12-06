--TEST--
Bad options throw ValueError before any connection is tried
--FILE--
<?php
$cases = [
    ['servers' => []],
    ['servers' => [42]],
    ['username' => 'only-user'],
    ['username' => 'u', 'password' => 'p', 'sasl_mechanism' => 'GSSAPI'],
    ['timeout' => 0],
    ['timeout' => 'soon'],
    ['max_retries' => -1],
    ['tls' => 'yes'],
    ['tls' => ['ca_file' => '/no/such/file.pem']],
    ['tls' => ['cert_file' => __FILE__]],
    ['tls' => ['nope' => 1]],
    ['sever' => 'typo:11222'],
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
option `sasl_mechanism`: `GSSAPI` is not one of PLAIN, SCRAM-SHA-512 or DIGEST-SHA-256
option `timeout` must be a positive number of seconds
option `timeout` must be a positive number of seconds
option `max_retries` must be a non-negative int
option `tls` must be a bool or an array
option `tls.ca_file`: cannot read `/no/such/file.pem`: %s
options `tls.cert_file` and `tls.key_file` must be given together
unknown option `tls.nope`
unknown option `sever`
int(0)
