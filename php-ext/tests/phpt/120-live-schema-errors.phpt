--TEST--
Live: protoSchemaErrors reports registered schema files the server could not use, until they are fixed
--SKIPIF--
<?php if (!getenv("INFINISPAN_LIVE")) die("skip set INFINISPAN_LIVE=1 with a server running"); ?>
--FILE--
<?php
require __DIR__ . '/live.inc';

$client = live_client();
$ours = fn() => array_filter(
    $client->protoSchemaErrors(),
    fn(string $file) => str_starts_with($file, 'php-schema-errors-'),
    ARRAY_FILTER_USE_KEY,
);
$good = "package php_se;\nmessage A { optional string x = 1; }\n";

$client->registerProtoSchema('php-schema-errors-good.proto', $good);
$client->registerProtoSchema('php-schema-errors-syntax.proto', "package php_se2;\nmessage B { optional strin x = 1 }\n");
$client->registerProtoSchema('php-schema-errors-twice.proto', $good);
$client->registerProtoSchema('php-schema-errors-imports.proto',
    "package php_se3;\nimport \"php-schema-errors-imported.proto\";\nmessage C { optional php_se4.D d = 1; }\n");
$errors = $ours();
ksort($errors);
foreach ($errors as $file => $message) {
    echo $file, ': ', preg_match('/Syntax error|Duplicate definition|not found/', $message, $m) ? $m[0] : $message, "\n";
}

$client->registerProtoSchema('php-schema-errors-imported.proto', "package php_se4;\nmessage D { optional string y = 1; }\n");
$client->registerProtoSchema('php-schema-errors-syntax.proto', "package php_se2;\nmessage B { optional string x = 1; }\n");
var_dump(array_keys($ours()));

$metadata = $client->cache('___protobuf_metadata');
foreach (['imports', 'imported', 'twice', 'syntax', 'good'] as $file) {
    $metadata->remove(Infinispan\ProtoStream::wrapString("php-schema-errors-$file.proto"));
}
var_dump($ours());
?>
--EXPECT--
php-schema-errors-imports.proto: not found
php-schema-errors-syntax.proto: Syntax error
php-schema-errors-twice.proto: Duplicate definition
array(1) {
  [0]=>
  string(29) "php-schema-errors-twice.proto"
}
array(0) {
}
