<?php
// FrankenPHP worker mode: the script stays loaded and serves request
// after request on the same thread.
require __DIR__ . '/handle.php';
while (frankenphp_handle_request('respond')) {
    gc_collect_cycles();
}
