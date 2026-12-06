--TEST--
Classes and exceptions are registered, and no runtime exists before the first call
--FILE--
<?php
foreach (['Client', 'Cache', 'Exception', 'ConnectionException', 'TimeoutException',
          'AuthenticationException', 'ServerException'] as $name) {
    echo $name, ': ', class_exists("Infinispan\\$name") ? 'yes' : 'no', "\n";
}
var_dump(is_subclass_of('Infinispan\ConnectionException', 'Infinispan\Exception'));
var_dump(is_subclass_of('Infinispan\Exception', 'Exception'));
var_dump(infinispan_process_info()['runtime_pid']);
?>
--EXPECT--
Client: yes
Cache: yes
Exception: yes
ConnectionException: yes
TimeoutException: yes
AuthenticationException: yes
ServerException: yes
bool(true)
bool(true)
NULL
