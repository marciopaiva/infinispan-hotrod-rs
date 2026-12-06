#!/usr/bin/env bash
# Starts a PHP-FPM pool of $WORKERS static workers with the extension,
# sends $REQUESTS requests through FastCGI, and checks that every worker
# built its runtime itself (after the fork) and connected exactly once,
# however many requests it served.
set -euo pipefail
EXT="${1:?path to the extension .so}"
WORKERS="${WORKERS:-3}"
REQUESTS="${REQUESTS:-30}"
FPM="${FPM:-php-fpm8.3}"
DIR="$(mktemp -d)"
HERE="$(cd "$(dirname "$0")" && pwd)"

cat > "$DIR/fpm.conf" <<CONF
[global]
error_log = $DIR/fpm.log
daemonize = no
[spike]
listen = $DIR/fpm.sock
pm = static
pm.max_children = $WORKERS
clear_env = no
php_admin_value[extension] = $EXT
CONF

"$FPM" -n -y "$DIR/fpm.conf" &
FPM_PID=$!
trap 'kill $FPM_PID 2>/dev/null; wait $FPM_PID 2>/dev/null || true' EXIT
for _ in $(seq 1 50); do [ -S "$DIR/fpm.sock" ] && break; sleep 0.1; done

for _ in $(seq 1 "$REQUESTS"); do
  SCRIPT_FILENAME="$HERE/request.php" REQUEST_METHOD=GET \
    cgi-fcgi -bind -connect "$DIR/fpm.sock" | sed '1,/^\r\?$/d'
done > "$DIR/results.jsonl"

php -n -d extension=json -r '
$rows = array_map(fn($l) => json_decode($l, true), file($argv[1], FILE_IGNORE_NEW_LINES | FILE_SKIP_EMPTY_LINES));
$fail = 0;
$byPid = [];
foreach ($rows as $r) {
    if (!$r["ok"] || !$r["removed"]) { echo "FAIL request: ", json_encode($r), "\n"; $fail++; }
    if ($r["runtime_pid"] !== $r["pid"]) { echo "FAIL runtime built in another process: ", json_encode($r), "\n"; $fail++; }
    $byPid[$r["pid"]][] = $r["connects"];
}
printf("%d requests over %d workers\n", count($rows), count($byPid));
foreach ($byPid as $pid => $connects) {
    printf("worker %d: %d requests, connects=%d\n", $pid, count($connects), max($connects));
    if (max($connects) !== 1) { echo "FAIL worker $pid connected ", max($connects), " times, expected once\n"; $fail++; }
}
if (count($rows) !== (int) $argv[2]) { echo "FAIL expected $argv[2] responses\n"; $fail++; }
exit($fail ? 1 : 0);
' "$DIR/results.jsonl" "$REQUESTS"
