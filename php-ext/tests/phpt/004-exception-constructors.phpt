--TEST--
The exception classes can be constructed from PHP, with Exception's arguments (#192)
--FILE--
<?php
$previous = new RuntimeException('cause');
foreach (['Exception', 'ConnectionException', 'TimeoutException', 'AuthenticationException',
          'ServerException', 'CounterOutOfBoundsException', 'CounterNotFoundException'] as $name) {
    $class = "Infinispan\\$name";
    $e = new $class("$name raised", 7, $previous);
    printf("%s: %s %d %s\n", $name, $e->getMessage(), $e->getCode(),
        $e->getPrevious() === $previous ? 'previous' : 'no previous');
}

$plain = new Infinispan\ServerException();
var_dump($plain->getMessage(), $plain->getCode());

try {
    throw new Infinispan\ConnectionException('down');
} catch (Infinispan\Exception $e) {
    echo get_class($e), ': ', $e->getMessage(), "\n";
}

// A userland subclass can call the parent constructor.
final class AppTimeout extends Infinispan\TimeoutException
{
    public function __construct(string $cache)
    {
        parent::__construct("$cache timed out", 42);
    }
}
$e = new AppTimeout('sessions');
echo $e->getMessage(), ' ', $e->getCode(), "\n";

// The handles still cannot be built without a client.
try {
    new Infinispan\Cache();
} catch (Throwable $e) {
    echo get_class($e), "\n";
}
?>
--EXPECT--
Exception: Exception raised 7 previous
ConnectionException: ConnectionException raised 7 previous
TimeoutException: TimeoutException raised 7 previous
AuthenticationException: AuthenticationException raised 7 previous
ServerException: ServerException raised 7 previous
CounterOutOfBoundsException: CounterOutOfBoundsException raised 7 previous
CounterNotFoundException: CounterNotFoundException raised 7 previous
string(0) ""
int(0)
Infinispan\ConnectionException: down
sessions timed out 42
Exception
