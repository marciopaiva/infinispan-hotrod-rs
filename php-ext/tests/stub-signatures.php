<?php

// Prints the signature of every class and function the infinispan
// extension declares, one per line, in a stable order. CI runs it twice,
// once with the extension loaded and once with only infinispan.stub.php,
// and compares the two, so the stub IDEs and static analysers read
// cannot drift from the extension.
//
//   php -d extension=.../libinfinispan.so php-ext/tests/stub-signatures.php
//   php php-ext/tests/stub-signatures.php php-ext/infinispan.stub.php

declare(strict_types=1);

if (isset($argv[1])) {
    if (extension_loaded('infinispan')) {
        fwrite(STDERR, "load either the extension or the stub, not both\n");
        exit(2);
    }
    require $argv[1];
} elseif (!extension_loaded('infinispan')) {
    fwrite(STDERR, "the infinispan extension is not loaded\n");
    exit(2);
}

function type_of(?ReflectionType $type): string
{
    if ($type === null) {
        return 'mixed';
    }
    if ($type instanceof ReflectionNamedType) {
        $name = $type->getName();
        return ($type->allowsNull() && $name !== 'mixed' && $name !== 'null' ? '?' : '') . $name;
    }
    $parts = array_map(fn ($part) => type_of($part), $type->getTypes());
    sort($parts);
    return implode($type instanceof ReflectionUnionType ? '|' : '&', $parts);
}

function parameter(ReflectionParameter $parameter): string
{
    $text = type_of($parameter->getType()) . ' $' . $parameter->getName();
    if ($parameter->isOptional()) {
        // Internal functions report a default only when their arginfo
        // carries one, so compare optionality and the value when known.
        $text .= ' = ' . ($parameter->isDefaultValueAvailable()
            ? var_export($parameter->getDefaultValue(), true)
            : '?');
    }
    return $text;
}

function signature(ReflectionFunctionAbstract $function): string
{
    $parameters = array_map('parameter', $function->getParameters());
    return $function->getName() . '(' . implode(', ', $parameters) . '): '
        . type_of($function->getReturnType());
}

$lines = [];
$classes = array_filter(
    array_merge(get_declared_classes(), get_declared_interfaces()),
    fn (string $class) => str_starts_with($class, 'Infinispan\\'),
);
foreach ($classes as $name) {
    $class = new ReflectionClass($name);
    $parent = $class->getParentClass();
    $interfaces = $class->getInterfaceNames();
    sort($interfaces);
    $lines[] = sprintf(
        'class %s%s%s',
        $name,
        $parent ? ' extends ' . $parent->getName() : '',
        $interfaces ? ' implements ' . implode(', ', $interfaces) : '',
    );
    foreach ($class->getMethods() as $method) {
        if ($method->getDeclaringClass()->getName() !== $name) {
            continue;
        }
        // ext-php-rs gives a class with no PHP constructor one that takes
        // nothing and throws; the stub leaves it out. The exception
        // classes get one too, which is a bug (#192), not a signature.
        if ($method->isConstructor() && $method->getNumberOfParameters() === 0
            && !$method->hasReturnType() && $method->isInternal()) {
            continue;
        }
        $modifiers = implode(' ', Reflection::getModifierNames($method->getModifiers()));
        $lines[] = "$name::$modifiers " . signature($method);
    }
}
$functions = get_defined_functions();
foreach (array_merge($functions['internal'], $functions['user']) as $function) {
    if (str_starts_with($function, 'infinispan_')) {
        $lines[] = 'function ' . signature(new ReflectionFunction($function));
    }
}
sort($lines);
echo implode("\n", $lines), "\n";
