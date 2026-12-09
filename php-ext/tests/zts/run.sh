#!/bin/sh
# The thread-safe PHP check (ADR 0034, step 2). Runs inside a
# dunglas/frankenphp image, whose PHP is a ZTS build, from the repository
# root, with the network of a host that runs ci/infinispan on
# 127.0.0.1:11222:
#
#   docker run --rm --network host -v "$PWD:/src" -w /src \
#     dunglas/frankenphp:1.14.1-php8.5-trixie sh php-ext/tests/zts/run.sh
#
# It builds the extension against that PHP, runs the .phpt suite, then
# serves requests through FrankenPHP in worker and classic mode and
# checks that each thread connects once and that concurrent requests
# overlap instead of queueing. Last, it lets FrankenPHP add and remove
# threads and checks that no connection leaks across that.
set -eu

php -r 'exit(PHP_ZTS ? 0 : 1);' || { echo "this PHP is not thread-safe" >&2; exit 1; }
echo "PHP $(php -r 'echo PHP_VERSION;') ZTS, $(frankenphp version)"

apt-get update -qq
apt-get install -y -qq --no-install-recommends curl ca-certificates build-essential clang libclang-dev >/dev/null
# fork.php and the .phpt fork case need pcntl, which the image leaves out.
docker-php-ext-install pcntl >/dev/null 2>&1 || install-php-extensions pcntl

curl -sSf https://sh.rustup.rs | sh -s -- -y -q --profile minimal --default-toolchain stable
. "$HOME/.cargo/env"
export CARGO_TARGET_DIR=/src/target/zts
cargo build -q -p infinispan --release
EXT="$CARGO_TARGET_DIR/release/libinfinispan.so"

echo "== .phpt suite"
RUN_TESTS=/tmp/run-tests.php
cp "$(php-config --prefix)/lib/php/build/run-tests.php" "$RUN_TESTS" 2>/dev/null \
    || curl -sSfo "$RUN_TESTS" "https://raw.githubusercontent.com/php/php-src/php-$(php -r 'echo PHP_VERSION;')/run-tests.php"
INFINISPAN_LIVE=1 php "$RUN_TESTS" -q --no-progress --no-color --show-diff \
    -d "extension=$EXT" php-ext/tests/phpt | tee /tmp/phpt.txt
grep -Eq "^Tests failed +: +0 " /tmp/phpt.txt
if grep -q "^SKIP" /tmp/phpt.txt; then
    echo "no test may skip here" >&2
    exit 1
fi

echo "== fork in the CLI"
php -d "extension=$EXT" php-ext/tests/fork.php

echo "== FrankenPHP"
DIR=$(mktemp -d)
cat > "$DIR/Caddyfile" <<CADDY
{
    auto_https off
    admin off
    frankenphp {
        num_threads 8
        php_ini extension $EXT
        worker {
            file /src/php-ext/tests/zts/worker.php
            num 4
        }
    }
}
http://127.0.0.1:8080 {
    root /src/php-ext/tests/zts
    php_server
}
CADDY
frankenphp run --config "$DIR/Caddyfile" > "$DIR/frankenphp.log" 2>&1 &
SERVER=$!
# Every request has a time limit, so a stuck request fails the job with
# the server log instead of hanging it.
get() {
    curl -sS -m 20 "$@" || { echo "request failed: $*" >&2; cat "$DIR/frankenphp.log" >&2; exit 1; }
}
for _ in $(seq 1 100); do
    curl -s -m 2 -o /dev/null http://127.0.0.1:8080/classic.php && break
    sleep 0.1
done

# Sequential requests: every thread that serves one builds its runtime in
# this process and connects once, however many requests it serves.
for _ in $(seq 1 40); do get http://127.0.0.1:8080/worker.php; done > "$DIR/sequential.jsonl"
for _ in $(seq 1 40); do get http://127.0.0.1:8080/classic.php; done >> "$DIR/sequential.jsonl"

# Concurrent requests that each wait 2 s on Infinispan: on separate
# threads they overlap. A process-wide lock would make them queue, and
# four would take 8 s. Wait for the requests by PID: a bare wait would
# also wait for the server, which runs until it is stopped.
for mode in worker classic; do
    PIDS=
    for n in 1 2 3 4; do
        get "http://127.0.0.1:8080/$mode.php?wait=2" > "$DIR/$mode-$n.json" &
        PIDS="$PIDS $!"
    done
    for pid in $PIDS; do
        wait "$pid"
    done
    cat "$DIR"/$mode-[1-4].json > "$DIR/concurrent-$mode.jsonl"
done

php -n -r '
$read = fn($f) => array_map(fn($l) => json_decode($l, true), file($f, FILE_IGNORE_NEW_LINES | FILE_SKIP_EMPTY_LINES));
$fail = 0;
$check = function (array $rows, string $what, int $expected) use (&$fail) {
    if (count($rows) !== $expected) { echo "FAIL $what: ", count($rows), " responses, expected $expected\n"; $fail++; }
    foreach ($rows as $r) {
        if (!($r["ok"] ?? false)) { echo "FAIL $what request: ", json_encode($r), "\n"; $fail++; }
        if (($r["runtime_pid"] ?? null) !== ($r["pid"] ?? -1)) { echo "FAIL $what runtime built in another process: ", json_encode($r), "\n"; $fail++; }
    }
};
$sequential = $read($argv[1] . "/sequential.jsonl");
$check($sequential, "sequential", 80);
$byThread = [];
foreach ($sequential as $r) { $byThread[$r["thread"]][] = $r["connects"]; }
printf("%d sequential requests over %d threads\n", count($sequential), count($byThread));
foreach ($byThread as $thread => $connects) {
    printf("thread %d: %d requests, connects=%d\n", $thread, count($connects), max($connects));
    if (max($connects) !== 1) { echo "FAIL thread $thread connected ", max($connects), " times, expected once\n"; $fail++; }
}
foreach (["worker", "classic"] as $mode) {
    $rows = $read($argv[1] . "/concurrent-$mode.jsonl");
    $check($rows, "concurrent $mode", 4);
    $threads = count(array_unique(array_column($rows, "thread")));
    $span = max(array_column($rows, "end")) - min(array_column($rows, "start"));
    printf("%s: 4 requests waiting 2 s each, on %d threads, took %.2f s\n", $mode, $threads, $span);
    if ($threads !== 4) { echo "FAIL $mode: expected 4 threads\n"; $fail++; }
    if ($span > 3.5) { echo "FAIL $mode: the requests queued instead of overlapping\n"; $fail++; }
    foreach ($rows as $r) { if ($r["event"] ?? true) { echo "FAIL $mode: unexpected event or no wait: ", json_encode($r), "\n"; $fail++; } }
}
exit($fail ? 1 : 0);
' "$DIR" || { cat "$DIR/frankenphp.log"; exit 1; }

# Stopping the server ends every PHP thread, and each closes its
# connections in gshutdown. It must exit without a crash or a hang.
# The server is this shell's child, so wait for it, with a watchdog that
# kills it after 30 s. Polling with kill -0 would also see the zombie it
# leaves until it is waited for.
kill -TERM "$SERVER"
( sleep 30; kill -KILL "$SERVER" 2>/dev/null ) &
WATCHDOG=$!
status=0
wait "$SERVER" || status=$?
kill "$WATCHDOG" 2>/dev/null || true
if [ "$status" -eq 137 ]; then
    echo "FrankenPHP did not stop within 30 s" >&2
    cat "$DIR/frankenphp.log"
    exit 1
fi
if grep -Eqi "panic|segmentation|fatal" "$DIR/frankenphp.log"; then
    echo "FrankenPHP logged a crash on shutdown (exit status $status):" >&2
    cat "$DIR/frankenphp.log"
    exit 1
fi
echo "FrankenPHP stopped cleanly (exit status $status)"

echo "== FrankenPHP thread autoscaling"
# With max_threads above num_threads, FrankenPHP adds threads under load
# and takes them down when idle. A thread taken down keeps its PHP state
# and comes back with it, so gshutdown does not run then: its connection
# stays open and is reused. The process holds at most one set per
# thread up to max_threads (ADR 0034). Two bursts with a downscale in
# between must leave the same number of sockets, and no thread may
# connect twice.
DIR=$(mktemp -d)
cat > "$DIR/Caddyfile" <<CADDY
{
    auto_https off
    admin off
    frankenphp {
        num_threads 2
        max_threads 10
        php_ini extension $EXT
    }
}
http://127.0.0.1:8080 {
    root /src/php-ext/tests/zts
    php_server
}
CADDY
frankenphp run --config "$DIR/Caddyfile" > "$DIR/frankenphp.log" 2>&1 &
SERVER=$!
for _ in $(seq 1 100); do
    curl -s -m 2 -o /dev/null http://127.0.0.1:8080/classic.php && break
    sleep 0.1
done
sockets() { ls -l "/proc/$SERVER/fd" | grep -c socket; }
burst() {
    PIDS=
    for n in 1 2 3 4 5 6 7 8; do
        get "http://127.0.0.1:8080/classic.php?wait=2" > "$DIR/$1-$n.json" &
        PIDS="$PIDS $!"
    done
    for pid in $PIDS; do
        wait "$pid"
    done
    cat "$DIR"/$1-[1-8].json > "$DIR/$1.jsonl"
}
burst first
first=$(sockets)
# FrankenPHP checks for idle threads every few seconds and takes down
# those idle for 5 s.
for _ in $(seq 1 60); do
    grep -q "downscaling thread" "$DIR/frankenphp.log" && break
    sleep 0.5
done
sleep 1
burst second
second=$(sockets)
kill -TERM "$SERVER"
( sleep 30; kill -KILL "$SERVER" 2>/dev/null ) &
WATCHDOG=$!
status=0
wait "$SERVER" || status=$?
kill "$WATCHDOG" 2>/dev/null || true

php -n -r '
$fail = 0;
$downscaled = substr_count(file_get_contents($argv[1] . "/frankenphp.log"), "downscaling thread");
$threads = [];
foreach (["first", "second"] as $burst) {
    foreach (file($argv[1] . "/$burst.jsonl", FILE_IGNORE_NEW_LINES | FILE_SKIP_EMPTY_LINES) as $line) {
        $r = json_decode($line, true);
        if (!($r["ok"] ?? false)) { echo "FAIL $burst request: $line\n"; $fail++; continue; }
        $threads[$r["thread"]] = max($threads[$r["thread"]] ?? 0, $r["connects"]);
    }
}
printf("%d threads served two bursts, %d downscaled in between; sockets %d then %d\n",
    count($threads), $downscaled, $argv[2], $argv[3]);
if ($downscaled === 0) { echo "FAIL no thread was downscaled\n"; $fail++; }
foreach ($threads as $thread => $connects) {
    if ($connects !== 1) { echo "FAIL thread $thread connected $connects times\n"; $fail++; }
}
if ($argv[3] > $argv[2]) { echo "FAIL the second burst opened new connections\n"; $fail++; }
if ($argv[4] !== "0") { echo "FAIL FrankenPHP exited with status $argv[4]\n"; $fail++; }
exit($fail ? 1 : 0);
' "$DIR" "$first" "$second" "$status" || { cat "$DIR/frankenphp.log"; exit 1; }
