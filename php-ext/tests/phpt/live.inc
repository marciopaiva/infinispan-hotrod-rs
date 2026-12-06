<?php
// Shared by the live tests: a client for the CI fixture's server.
function live_client(array $extra = []): Infinispan\Client {
    return new Infinispan\Client($extra + [
        'servers' => getenv('INFINISPAN_ADDR') ?: '127.0.0.1:11222',
        'username' => getenv('INFINISPAN_USER') ?: 'testuser',
        'password' => getenv('INFINISPAN_PASS') ?: 'testpass',
    ]);
}
