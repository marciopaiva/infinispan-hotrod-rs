--TEST--
ProtoStream: wraps keys and values byte for byte as the Java client does, and unwraps them
--FILE--
<?php
use Infinispan\ProtoStream as P;

// Bytes the Java ProtoStream library wrote for each value
// (ci/interop/java, `vectors`): a key is found only by its exact bytes.
$vectors = [
    ['4a026b33', P::wrapString('k3')],
    ['4a00', P::wrapString('')],
    ['4a0d61c3a7c3a36f20e69db1e4baac', P::wrapString('ação 東京')],
    ['2800', P::wrapInt32(0)],
    ['2801', P::wrapInt32(1)],
    ['28ffffffffffffffffff01', P::wrapInt32(-1)],
    ['2880808080f8ffffffff01', P::wrapInt32(-2147483648)],
    ['28ffffffff07', P::wrapInt32(2147483647)],
    ['1800', P::wrapInt64(0)],
    ['18ffffffffffffffffff01', P::wrapInt64(-1)],
    ['1880808080808080808001', P::wrapInt64(PHP_INT_MIN)],
    ['18ffffffffffffffff7f', P::wrapInt64(PHP_INT_MAX)],
    ['188096b38210', P::wrapInt64(4300000000)],
    ['4001', P::wrapBool(true)],
    ['4000', P::wrapBool(false)],
    ['09000000000000f83f', P::wrapDouble(1.5)],
    ['090000000000000080', P::wrapDouble(-0.0)],
    ['5200', P::wrapBytes('')],
    ['52030102ff', P::wrapBytes("\x01\x02\xff")],
    ['82010f696e7465726f702e50726f647563748a010b0a07777261707065641007',
        P::wrapMessage('interop.Product', hex2bin('0a07777261707065641007'))],
    ['9801a18d068a010a0a0874797065642d6964',
        P::wrapMessageWithId(100001, hex2bin('0a0874797065642d6964'))],
];
foreach ($vectors as $i => [$java, $ours]) {
    if (bin2hex($ours) !== $java) {
        echo "vector $i: ", bin2hex($ours), " != $java\n";
    }
}
echo count($vectors), " vectors checked\n";

// Unwrapping gives the values back.
foreach ([
    '4a0d61c3a7c3a36f20e69db1e4baac', '28ffffffffffffffffff01', '188096b38210',
    '4000', '09000000000000f83f', '1500002040', '52030102ff',
] as $hex) {
    $u = P::unwrap(hex2bin($hex));
    echo $u['type'], ' ', var_export($u['type'] === 'bytes' ? bin2hex($u['value']) : $u['value'], true), "\n";
}
var_dump(P::unwrap(hex2bin('82010f696e7465726f702e50726f647563748a010b0a07777261707065641007')) ===
    ['type' => 'message', 'type_name' => 'interop.Product', 'type_id' => null, 'message' => hex2bin('0a07777261707065641007')]);
var_dump(P::unwrap(hex2bin('9801a18d068a010a0a0874797065642d6964')) ===
    ['type' => 'message', 'type_name' => null, 'type_id' => 100001, 'message' => hex2bin('0a0874797065642d6964')]);
// A uint64 above PHP_INT_MAX keeps every digit as a string.
var_dump(P::unwrap("\x20\xff\xff\xff\xff\xff\xff\xff\xff\xff\x01")['value']);

// Bad arguments and bytes that are not a WrappedMessage are errors.
foreach ([
    fn() => P::wrapInt32(2147483648),
    fn() => P::wrapInt32(-2147483649),
    fn() => P::wrapMessageWithId(-1, ''),
    fn() => P::unwrap(''),
    fn() => P::unwrap("\x4a\x05a"),
    fn() => P::unwrap("\x48\x01"),
    fn() => P::unwrap("\x4a\x02\xc3\x28"),
    fn() => P::unwrap("\x8a\x01\x00"),
] as $call) {
    try {
        $call();
        echo "no error\n";
    } catch (ValueError $e) {
        echo "ValueError\n";
    }
}
var_dump((new ReflectionClass(P::class))->isFinal());
?>
--EXPECT--
21 vectors checked
string 'ação 東京'
int32 -1
int64 4300000000
bool false
double 1.5
float 2.5
bytes '0102ff'
bool(true)
bool(true)
string(20) "18446744073709551615"
ValueError
ValueError
ValueError
ValueError
ValueError
ValueError
ValueError
ValueError
bool(true)
