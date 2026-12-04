<?php
declare(strict_types=1);

use Componenta\Idempotency\{Claim, Completed, Executor, InProgress, Policy, Request, StoreException};
use Componenta\Idempotency\Cycle\{DedicatedDatabaseFactory, PostgresStore};
use Componenta\Idempotency\Cycle\Tests\Fixture;
use Cycle\Database\DatabaseInterface;

require dirname(__DIR__) . '/vendor/autoload.php';

$schema = $argv[1] ?? throw new InvalidArgumentException('Missing schema.');
$worker = $argv[2] ?? throw new InvalidArgumentException('Missing worker identifier.');
if (!str_starts_with($schema, 'idempotency_test_') || !preg_match('/\A[a-z0-9-]+\z/', $worker)) {
    throw new InvalidArgumentException('Benchmark requires a dedicated test schema and worker identifier.');
}
$profile = $argv[3] ?? 'dedicated';
if (!in_array($profile, ['dedicated', 'borrowed'], true)) {
    throw new InvalidArgumentException('Unknown benchmark connection profile.');
}
$databaseForProfile = static function () use ($schema, $profile): DatabaseInterface {
    if ($profile === 'borrowed') {
        return Fixture::database($schema);
    }
    $password = getenv('IDEMPOTENCY_TEST_PASSWORD');
    return DedicatedDatabaseFactory::create(
        (string) getenv('IDEMPOTENCY_TEST_DSN'),
        (string) (getenv('IDEMPOTENCY_TEST_USER') ?: 'idempotency_test'),
        $password === false ? null : $password,
        statementTimeoutMilliseconds: 20000,
    );
};
$database = $databaseForProfile();
$driver = $database->getDriver(DatabaseInterface::WRITE);
$driver->connect();
$maxPayloadBytes = in_array($worker, ['payload-max', 'payload-fault'], true) ? 64 * 1024 * 1024 : 16 * 1024 * 1024;
$store = new PostgresStore($database, $schema, 20000, maxPayloadBytes: $maxPayloadBytes);

echo "ready\n";
fflush(STDOUT);
if (fgets(STDIN) !== "go\n") {
    throw new RuntimeException('Missing benchmark barrier.');
}
memory_reset_peak_usage();
$baseline = memory_get_usage(true);
$started = hrtime(true);
try {
    if ($worker === 'payload-fault') {
        if ($profile !== 'dedicated') {
            throw new RuntimeException('The constrained failure worker requires the dedicated driver.');
        }
        $request = Request::fromPayload('benchmark-fault', 'large-result', 'synthetic input');
        $policy = new Policy(600, 86400);
        $claim = $store->acquire($request, $policy);
        if (!$claim instanceof Claim) {
            throw new RuntimeException('Expected a new claim.');
        }
        // A fixture CHECK constraint rejects the definitive payload. Zeros
        // exercise the worst-case escaping expansion on Cycle's old error path.
        $payload = str_repeat("\0", $maxPayloadBytes);
        try {
            $store->complete($claim, $payload);
            throw new RuntimeException('Expected server-side payload rejection.');
        } catch (StoreException $error) {
            if ($error->getMessage() !== 'PostgreSQL driver failure (SQLSTATE 23514).') {
                throw $error;
            }
        }
        unset($payload);
        if (!$store->inspect($request) instanceof InProgress
            || !$store->complete($claim, 'x')) {
            throw new RuntimeException('Failed statement corrupted ownership or connection reuse.');
        }
        $result = $store->inspect($request);
        if (!$result instanceof Completed || $result->payload !== 'x') {
            throw new RuntimeException('Recovery after a large rejected payload failed.');
        }
        $report = ['payload_bytes' => $maxPayloadBytes, 'sqlstate' => '23514',
            'memory_limit' => ini_get('memory_limit'), 'recovered' => true];
    } elseif ($worker === 'payload' || $worker === 'payload-max') {
        $request = Request::fromPayload('benchmark-payload', $worker, 'synthetic input');
        $policy = new Policy(600, 86400);
        $claim = $store->acquire($request, $policy);
        if (!$claim instanceof Claim) {
            throw new RuntimeException('Expected a new claim.');
        }
        // Incompressible synthetic binary data exercises real TOAST, wire and
        // PHP allocation costs rather than benefiting from a repetitive pattern.
        $payload = random_bytes($maxPayloadBytes);
        $payload[0] = "\0";
        $payload[1] = "\xff";
        $hash = hash('sha256', $payload);
        try {
            $store->complete($claim, $payload . 'x');
            throw new RuntimeException('Oversized payload was accepted.');
        } catch (StoreException) {
            if (!$store->inspect($request) instanceof InProgress) {
                throw new RuntimeException('Oversized payload altered the claim.');
            }
        }
        $writeStarted = hrtime(true);
        if (!$store->complete($claim, $payload)) {
            throw new RuntimeException('Exact-limit payload was rejected.');
        }
        $writeNs = hrtime(true) - $writeStarted;
        unset($payload);
        // Replay via another connection, so a stale in-process value cannot pass.
        // The default-limit reader must also replay results retained under a
        // previously larger write limit; the write limit is not a read filter.
        $read = new PostgresStore($databaseForProfile(), $schema, 20000);
        $readStarted = hrtime(true);
        $result = $read->acquire($request, $policy);
        $readNs = hrtime(true) - $readStarted;
        if (!$result instanceof Completed || strlen($result->payload) !== $maxPayloadBytes
            || hash('sha256', $result->payload) !== $hash) {
            throw new RuntimeException('Large binary replay differs from the original.');
        }
        $report = [
            'payload_bytes' => strlen($result->payload), 'write_ns' => $writeNs,
            'replay_ns' => $readNs, 'reader_write_limit_bytes' => 16 * 1024 * 1024,
            'memory_limit' => ini_get('memory_limit'),
        ];
    } else {
        $executor = new Executor($store, new Policy(600, 86400));
        $samples = [];
        for ($i = 0; $i < 60; ++$i) {
            $begin = hrtime(true);
            $request = Request::fromPayload('benchmark-keys', $worker . '-' . $i, 'synthetic input');
            $payload = "\0\xff" . $worker . '-' . $i;
            $calls = 0;
            $operation = static function () use (&$calls, $payload): string {
                ++$calls;
                return $payload;
            };
            if ($executor->execute($request, $operation) !== $payload
                || $executor->execute($request, $operation) !== $payload || $calls !== 1) {
                throw new RuntimeException('Independent key did not execute exactly once and replay.');
            }
            $samples[] = hrtime(true) - $begin;
        }
        $report = ['cycles' => count($samples), 'samples_ns' => $samples];
    }
    $report['profile'] = $profile;
    $report['elapsed_ns'] = hrtime(true) - $started;
    $report['baseline_bytes'] = $baseline;
    $report['peak_bytes'] = memory_get_peak_usage(true);
    echo json_encode($report, JSON_THROW_ON_ERROR), PHP_EOL;
} finally {
    $driver->disconnect();
}
