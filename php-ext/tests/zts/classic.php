<?php
// FrankenPHP classic mode: the script runs anew for each request, on any
// of the threads not reserved for workers.
require __DIR__ . '/handle.php';
respond();
