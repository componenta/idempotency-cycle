<?php
declare(strict_types=1);

use Componenta\Idempotency\{Claim, InProgress, Policy, Request};
use Componenta\Idempotency\Cycle\PostgresStore;
use Componenta\Idempotency\Cycle\Tests\Fixture;

require dirname(__DIR__) . '/vendor/autoload.php';

$schema = $argv[1] ?? throw new \InvalidArgumentException('Missing schema.');
$database = Fixture::database($schema);
$driver = $database->getDriver(\Cycle\Database\DatabaseInterface::WRITE);
$statement = $driver->query('SELECT pg_backend_pid()');
try {
    echo (int) $statement->fetchColumn(), PHP_EOL;
    fflush(STDOUT);
} finally {
    $statement->close();
}
$store = new PostgresStore($database, $schema, 20000);
if (fgets(STDIN) !== "go\n") {
    throw new \RuntimeException('Missing acquisition barrier.');
}
$result = $store->acquire(Request::fromPayload('concurrency', 'same-key', 'same-body'), new Policy(60, 120));
echo match (true) {
    $result instanceof Claim => 'claim',
    $result instanceof InProgress => 'in-progress',
    default => throw new \RuntimeException('Unexpected acquisition outcome.'),
}, PHP_EOL;
// Intentionally exit without settlement: another process must not steal ownership.
