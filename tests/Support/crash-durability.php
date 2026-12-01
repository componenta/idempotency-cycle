<?php
declare(strict_types=1);

use Componenta\Idempotency\{Attempt, Claim, Completed, Conflict, ExecutionBlockedException, Executor, InProgress, Policy, Request, Retryable, Unknown};
use Componenta\Idempotency\Cycle\PostgresStore;
use Componenta\Idempotency\Cycle\Tests\Fixture;
use Cycle\Database\DatabaseInterface;

// Only the isolated test database is supported. Never run this on production.
if (getenv('IDEMPOTENCY_CRASH_TEST') !== '1' || count($argv) !== 3 || !in_array($argv[1], ['prepare', 'verify'], true)) {
    throw new InvalidArgumentException('Use IDEMPOTENCY_CRASH_TEST=1 with prepare|verify and an isolated fixture file.');
}
require dirname(__DIR__, 2) . '/vendor/autoload.php';
umask(0077);

function check(bool $condition, string $message): void
{
    if (!$condition) {
        throw new RuntimeException($message);
    }
}

function request(string $key): Request
{
    return Request::fromPayload("\0crash\xff", $key, 'input');
}

function acquire(PostgresStore $store, string $key, Policy $policy): Claim
{
    $claim = $store->acquire(request($key), $policy);
    check($claim instanceof Claim, 'Expected a new claim for ' . $key);
    return $claim;
}

const PAYLOAD = "\0verified\xff\r\n";
$policy = new Policy(60, 120);
$path = $argv[2];

if ($argv[1] === 'prepare') {
    $fixture = new Fixture();
    try {
        // Force logical time ahead of wall time to make clock regression and
        // deadline equality reproducible across separate processes and restart.
        $fixture->advance(86400);
        $store = $fixture->store();
        $completed = acquire($store, 'completed', $policy);
        check($store->complete($completed, PAYLOAD), 'Initial completion failed.');
        $retryable = acquire($store, 'retryable', $policy);
        check($store->abandon($retryable), 'Initial abandonment failed.');
        $unknown = acquire($store, 'unknown', $policy);
        check($store->markUnknown($unknown), 'Initial uncertainty transition failed.');
        $expired = acquire($store, 'expired-active', new Policy(2, 120));
        $terminal = acquire($store, 'expired-terminal', new Policy(60, 2));
        check($store->complete($terminal, 'expired'), 'Short-retention completion failed.');
        acquire($store, 'live', $policy);
        $fixture->advance(2);

        $saved = $store->inspect(request('completed'));
        $retry = $store->inspect(request('retryable'));
        $live = $store->inspect(request('live'));
        $expiredState = $store->inspect(request('expired-active'));
        check($saved instanceof Completed && $saved->payload === PAYLOAD, 'Completed precondition failed.');
        check($retry instanceof Retryable && $live instanceof InProgress, 'Retained precondition failed.');
        check($expiredState instanceof Unknown && $expiredState->attempt->id === $expired->attempt->id, 'Lease expiry precondition failed.');
        check($store->inspect(request('expired-terminal')) === null, 'Retention expiry precondition failed.');
        $statement = $fixture->driver()->query('SELECT observed FROM ' . $fixture->table('idempotency_clock'));
        try {
            $instant = (int) $statement->fetchColumn();
        } finally {
            $statement->close();
        }
        // Synthetic credentials are kept only in the private runner temp directory.
        // No fixture file or owner token is printed or uploaded as an artifact.
        $state = json_encode([
            'schema' => $fixture->schema,
            'clock' => $instant,
            'completedUntil' => $saved->expiresAt,
            'retryableUntil' => $retry->expiresAt,
            'liveUntil' => $live->leaseUntil,
            'expiredAttempt' => $expired->attempt->id,
            'expiredToken' => $expired->token(),
            'unknownAttempt' => $unknown->attempt->id,
            'retryableAttempt' => $retryable->attempt->id,
        ], JSON_THROW_ON_ERROR);
        $file = fopen($path, 'xb');
        check(is_resource($file), 'Could not create the private fixture file.');
        try {
            check(fwrite($file, $state) === strlen($state), 'Could not write the fixture file.');
        } finally {
            fclose($file);
        }
    } catch (Throwable $failure) {
        $fixture->close();
        throw $failure;
    }
    // Leave the committed schema intact. Process exit disconnects its sessions.
    echo "Prepared six durable records and an advanced logical clock.\n";
    exit(0);
}

$state = json_decode(file_get_contents($path), true, 16, JSON_THROW_ON_ERROR);
$schema = $state['schema'];
check(is_string($schema) && preg_match('/\Aidempotency_test_[0-9a-f]{16}\z/', $schema) === 1, 'Invalid fixture schema.');
$db = Fixture::database($schema);
$driver = $db->getDriver(DatabaseInterface::WRITE);
$clock = '"' . $schema . '"."idempotency_clock"';
$statement = $driver->query("SELECT observed FROM $clock");
try {
    check((int) $statement->fetchColumn() === $state['clock'], 'Logical clock regressed across restart.');
} finally {
    $statement->close();
}
$store = new PostgresStore($db, $schema);
$saved = $store->inspect(request('completed'));
check($saved instanceof Completed && $saved->payload === PAYLOAD && $saved->expiresAt === $state['completedUntil'], 'Completed bytes or deadline changed.');
$live = $store->inspect(request('live'));
check($live instanceof InProgress && $live->leaseUntil === $state['liveUntil'], 'Live lease changed.');
$retry = $store->inspect(request('retryable'));
check($retry instanceof Retryable && $retry->expiresAt === $state['retryableUntil'], 'Retryable deadline changed.');
check($store->inspect(request('expired-terminal')) === null, 'Expired result revived.');
check($store->acquire(Request::fromPayload(request('completed')->scope, 'completed', 'different'), $policy) === Conflict::FingerprintMismatch, 'Retained fingerprint changed.');

$expired = new Attempt(request('expired-active'), $state['expiredAttempt']);
$unknown = new Attempt(request('unknown'), $state['unknownAttempt']);
foreach ([$expired, $unknown] as $attempt) {
    $result = $store->inspect($attempt->request);
    check($result instanceof Unknown && $result->attempt->id === $attempt->id, 'Unknown attempt changed.');
}
$found = $store->findUnknown(10);
check(array_map(static fn (Attempt $a): string => $a->id, $found) === [$expired->id, $unknown->id], 'Unknown discovery changed.');
$calls = 0;
$executor = new Executor($store, $policy);
$operation = static function () use (&$calls): string {
    ++$calls;
    return 'must not execute';
};
check($executor->execute(request('completed'), $operation) === PAYLOAD, 'Completed replay failed.');
try {
    $executor->execute($expired->request, $operation);
    throw new RuntimeException('An expired unresolved attempt was executed again.');
} catch (ExecutionBlockedException $failure) {
    check($failure->reason instanceof Unknown && $failure->reason->attempt->id === $expired->id, 'Unexpected execution block.');
}
check($calls === 0, 'An already acquired operation was executed again.');
$owner = new Claim($expired, $state['expiredToken']);
check(!$store->renew($owner), 'An expired lease was renewed.');
check($store->complete($owner, PAYLOAD), 'Original owner could not settle after restart.');
check(!$store->complete($owner, 'overwrite'), 'Terminal owner was not invalidated.');
check($store->resolveCompleted($unknown, PAYLOAD), 'Privileged recovery failed after restart.');
check(!$store->resolveRetryable($unknown), 'Terminal recovery was not invalidated.');
check($store->pruneExpired() === 1, 'Cleanup did not remove exactly the expired terminal record.');
check($store->findUnknown() === [], 'Settled attempts remained discoverable.');
$next = acquire($store, 'retryable', $policy);
check($next->attempt->id !== $state['retryableAttempt'], 'Retry reused the original attempt.');
check($executor->execute($expired->request, $operation) === PAYLOAD && $calls === 0, 'Reconciled replay invoked the operation.');
// Only drop the dedicated synthetic schema after all verification succeeds.
$driver->execute('DROP SCHEMA "' . $schema . '" CASCADE');
$driver->disconnect();
echo "Verified durable states, clock, binary replay, ownership and recovery after crash.\n";
