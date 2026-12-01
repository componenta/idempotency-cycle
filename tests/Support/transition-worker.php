<?php
declare(strict_types=1);

use Componenta\Idempotency\{Attempt, Claim, Conflict, InProgress, Policy, Request, Unknown};
use Componenta\Idempotency\Cycle\PostgresStore;
use Componenta\Idempotency\Cycle\Tests\Fixture;
use Cycle\Database\DatabaseInterface;

require dirname(__DIR__, 2) . '/vendor/autoload.php';

$schema = $argv[1] ?? throw new InvalidArgumentException('Missing schema.');
$database = Fixture::database($schema);
$driver = $database->getDriver(DatabaseInterface::WRITE);
$statement = $driver->query('SELECT pg_backend_pid()');
try {
    echo (int) $statement->fetchColumn(), PHP_EOL;
    fflush(STDOUT);
} finally {
    $statement->close();
}
$line = fgets(STDIN);
if ($line === false) {
    throw new RuntimeException('Missing transition command.');
}
$command = json_decode($line, true, 8, JSON_THROW_ON_ERROR);
$request = Request::fromPayload('concurrency', 'transition', $command['input'] ?? 'body');
$attempt = new Attempt($request, $command['attempt']);
$store = new PostgresStore($database, $schema, 20000);

$result = match ($command['operation']) {
    'inspect' => (static function () use ($store, $request, $attempt): string {
        $state = $store->inspect($request);
        return $state instanceof Unknown && $state->attempt->id === $attempt->id
            ? 'unknown'
            : get_debug_type($state);
    })(),
    'renew' => $store->renew(new Claim($attempt, $command['token'])),
    'complete' => $store->complete(new Claim($attempt, $command['token']), 'owner-result'),
    'resolve' => $store->resolveCompleted($attempt, 'recovery-result'),
    'prune' => $store->pruneExpired(1),
    'acquire' => match (true) {
        ($result = $store->acquire($request, new Policy(60, 120))) instanceof Claim => 'claim',
        $result instanceof InProgress => 'in-progress',
        $result === Conflict::FingerprintMismatch => 'conflict',
        default => throw new RuntimeException('Unexpected acquisition outcome.'),
    },
    default => throw new InvalidArgumentException('Unsupported transition command.'),
};
echo json_encode($result, JSON_THROW_ON_ERROR), PHP_EOL;
