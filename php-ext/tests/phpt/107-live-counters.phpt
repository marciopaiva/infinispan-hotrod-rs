--TEST--
Live: strong and weak counters, bounds and missing counters
--SKIPIF--
<?php if (!getenv("INFINISPAN_LIVE")) die("skip set INFINISPAN_LIVE=1 with a server running"); ?>
--FILE--
<?php
require __DIR__ . '/live.inc';
$counters = live_client()->counters();
$suffix = bin2hex(random_bytes(4));
[$strong, $bounded, $weak, $missing] = ["php-strong-$suffix", "php-bounded-$suffix", "php-weak-$suffix", "php-missing-$suffix"];

var_dump($counters->defineStrong($strong, initial: 10));
var_dump($counters->defineStrong($strong));
var_dump($counters->isDefined($strong), in_array($strong, $counters->names(), true));
try { $counters->defineStrong($bounded, lower: 5, upper: 1); } catch (ValueError $e) { echo "ValueError\n"; }

$counter = $counters->strong($strong);
var_dump($counter->getName(), $counter->value());
var_dump($counter->incrementAndGet(), $counter->addAndGet(5), $counter->decrementAndGet());
var_dump($counter->compareAndSet(15, 20), $counter->compareAndSet(15, 30), $counter->value());
var_dump($counter->compareAndSwap(20, 21), $counter->getAndSet(100), $counter->value());
$counter->reset();
var_dump($counter->value());

$counters->defineStrong($bounded, initial: 0, lower: 0, upper: 2, persistent: false);
$b = $counters->strong($bounded);
$b->incrementAndGet(); $b->incrementAndGet();
try { $b->incrementAndGet(); } catch (Infinispan\CounterOutOfBoundsException $e) { echo "out of bounds\n"; }
var_dump($b->value());
$config = $counters->configuration($bounded);
var_dump($config['weak'], $config['lower'], $config['upper'], $config['concurrency_level'], $config['persistent']);

var_dump($counters->defineWeak($weak, initial: 1, concurrencyLevel: 4));
$w = $counters->weak($weak);
$w->increment(); $w->add(10); $w->decrement();
var_dump($w->value());
var_dump($counters->configuration($weak)['concurrency_level'], $counters->configuration($weak)['weak']);

var_dump($counters->configuration($missing), $counters->isDefined($missing));
try { $counters->strong($missing)->value(); } catch (Infinispan\CounterNotFoundException $e) { echo "not found\n"; }

$counter->addAndGet(7);
$counters->remove($strong);
var_dump($counters->isDefined($strong), $counter->value());
foreach ([$strong, $bounded, $weak] as $name) { $counters->remove($name); }
?>
--EXPECTF--
bool(true)
bool(false)
bool(true)
bool(true)
ValueError
string(%d) "php-strong-%s"
int(10)
int(11)
int(16)
int(15)
bool(true)
bool(false)
int(20)
int(20)
int(21)
int(100)
int(10)
out of bounds
int(2)
bool(false)
int(0)
int(2)
NULL
bool(false)
bool(true)
int(11)
int(4)
bool(true)
NULL
bool(false)
not found
bool(true)
int(10)
