<?php
// SASL EXTERNAL (ADR 0047) against the server of ci/infinispan-tls that
// offers nothing else, on port 21223: through the options and through a
// URI, and with a certificate the server does not trust. It is not a
// .phpt because it needs a server the live suite does not start.
//
//   ci/infinispan-tls/setup.sh
//   php -d extension=target/release/libinfinispan.so php-ext/tests/external.php
//   ci/infinispan-tls/teardown.sh

$server = getenv('INFINISPAN_TLS_EXTERNAL_ADDR') ?: '127.0.0.1:21223';
$certs = getenv('INFINISPAN_TLS_CERT_DIR') ?: __DIR__ . '/../../ci/infinispan-tls/generated';

function options(string $server, string $certs, string $name): array
{
    return [
        'servers' => $server,
        'sasl_mechanism' => 'EXTERNAL',
        'tls' => [
            'server_name' => 'localhost',
            'ca_file' => "$certs/ca-cert.pem",
            'cert_file' => "$certs/$name-cert.pem",
            'key_file' => "$certs/$name-key.pem",
        ],
    ];
}

$uri = "hotrods://$server?sni_host=localhost&trust_ca=$certs/ca-cert.pem"
    . "&client_cert=$certs/client-cert.pem&client_key=$certs/client-key.pem";
$accepted = [
    'options' => options($server, $certs, 'client'),
    'URI' => ['uri' => "$uri&sasl_mechanism=EXTERNAL"],
    'URI and option' => ['uri' => $uri, 'sasl_mechanism' => 'EXTERNAL'],
];
foreach ($accepted as $how => $options) {
    $cache = (new Infinispan\Client($options))->cache('default');
    $cache->put('php-external', $how);
    if ($cache->get('php-external') !== $how) {
        fwrite(STDERR, "$how: the value did not come back\n");
        exit(1);
    }
    echo "$how: authenticated\n";
}

try {
    new Infinispan\Client(options($server, $certs, 'stranger'));
    fwrite(STDERR, "the untrusted certificate was accepted\n");
    exit(1);
} catch (Infinispan\Exception $e) {
    echo 'untrusted certificate: ', get_class($e), "\n";
}
