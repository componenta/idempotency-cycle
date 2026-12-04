<?php
declare(strict_types=1);

use Componenta\Idempotency\{Claim, Policy, Request};
use Componenta\Idempotency\Cycle\{DedicatedDatabaseFactory, PostgresStore};
use Componenta\Idempotency\Cycle\Internal\UnknownDiscoveryQuery;
use Componenta\Idempotency\Cycle\Tests\Fixture;
use Componenta\Idempotency\Cycle\Tests\Support\Process;

require dirname(__DIR__) . '/vendor/autoload.php';

// This is a correctness-checked benchmark, not a timing-sensitive unit test.
// It only uses a random dedicated test schema; never point the fixture at production.
/** @return array{wall_ms:float,reports:list<array<string,mixed>>} */
function runWorkers(Fixture $fixture, array $workers, string $profile = 'dedicated'): array
{
    $processes = [];
    try {
        foreach ($workers as $name) {
            $processes[] = $process = new Process([
                PHP_BINARY, '-d', $name === 'payload-max' ? 'memory_limit=512M' : 'memory_limit=256M',
                '-d', 'zend.exception_ignore_args=1',
                __DIR__ . '/benchmark-worker.php', $fixture->schema, $name, $profile,
            ]);
            if ($process->readLine() !== "ready\n") {
                throw new RuntimeException('Unexpected readiness message.');
            }
        }
        $started = hrtime(true);
        foreach ($processes as $process) {
            $process->send("go\n");
        }
        $reports = [];
        foreach ($processes as $process) {
            $report = json_decode($process->readFinalLine(60000), true, 16, JSON_THROW_ON_ERROR);
            if (!is_array($report) || ($report['profile'] ?? null) !== $profile) {
                throw new RuntimeException('Invalid benchmark report.');
            }
            $reports[] = $report;
        }
        return ['wall_ms' => (hrtime(true) - $started) / 1e6, 'reports' => $reports];
    } finally {
        foreach ($processes as $process) {
            $process->close();
        }
    }
}

/** @param array{wall_ms:float,reports:list<array<string,mixed>>} $run */
function summarizeWave(array $run, int $workerCount): array
{
    $samples = [];
    foreach ($run['reports'] as $report) {
        if (($report['cycles'] ?? null) !== 60 || count($report['samples_ns'] ?? []) !== 60) {
            throw new RuntimeException('Worker did not complete the entire workload.');
        }
        foreach ($report['samples_ns'] as $duration) {
            if (!is_int($duration) || $duration <= 0) {
                throw new RuntimeException('Invalid latency sample.');
            }
            $samples[] = $duration;
        }
    }
    if (count($samples) !== $workerCount * 60) {
        throw new RuntimeException('Missing completed worker cycles.');
    }
    sort($samples, SORT_NUMERIC);
    $quantile = static fn (float $p): float => $samples[(int) ceil(count($samples) * $p) - 1] / 1e6;
    return [
        'workers' => $workerCount, 'cycles' => count($samples),
        'wall_ms' => $run['wall_ms'], 'cycles_per_second' => count($samples) * 1000 / $run['wall_ms'],
        'p50_ms' => $quantile(0.5), 'p95_ms' => $quantile(0.95), 'p99_ms' => $quantile(0.99),
        'max_worker_peak_bytes' => max(array_column($run['reports'], 'peak_bytes')),
    ];
}

/**
 * Compare the same correctness-checked workload on independent installations.
 * Using separate schemas avoids accidental replay of a previous profile's rows.
 *
 * @return array<string,mixed>
 */
function measureBorrowedProfile(): array
{
    $fixture = new Fixture();
    try {
        return [
            'single_worker' => summarizeWave(runWorkers($fixture, ['single-0'], 'borrowed'), 1),
            'four_workers' => summarizeWave(runWorkers($fixture, ['parallel-0', 'parallel-1', 'parallel-2', 'parallel-3'], 'borrowed'), 4),
            'large_payload' => runWorkers($fixture, ['payload'], 'borrowed')['reports'][0],
            'maximum_payload' => runWorkers($fixture, ['payload-max'], 'borrowed')['reports'][0],
        ];
    } finally {
        $fixture->close();
    }
}

/** @return array<string,mixed> */
function measureFailedPayload(): array
{
    $fixture = new Fixture();
    try {
        $fixture->driver()->execute('ALTER TABLE ' . $fixture->table()
            . ' ADD CHECK (payload IS NULL OR octet_length(payload) <= 1)');
        // This worker runs with 256 MiB, unlike the successful 64 MiB replay
        // benchmark's larger budget. Completion must report a recoverable error.
        $report = runWorkers($fixture, ['payload-fault'])['reports'][0];
        if (($report['recovered'] ?? null) !== true || ($report['sqlstate'] ?? null) !== '23514'
            || ($report['payload_bytes'] ?? null) !== 64 * 1024 * 1024) {
            throw new RuntimeException('Large rejected payload verification did not finish.');
        }
        return $report;
    } finally {
        $fixture->close();
    }
}

/** @return array<string,mixed> */
function measureDiscovery(bool $dense = false): array
{
    $fixture = new Fixture();
    try {
        $fixture->advance(86400);
        $clock = $fixture->table('idempotency_clock');
        $table = $fixture->table();
        $driver = $fixture->driver();
        // Test-only bulk fixture: avoid timing thousands of setup acquisitions.
        // Synthetic credentials never leave this disposable schema.
        $delta = $dense ? -1 : 86400;
        $count = $driver->execute("INSERT INTO $table
            (scope, operation_key, fingerprint, attempt, token_hash, state, deadline, lease_seconds, retention_seconds, payload)
            SELECT convert_to('sparse-active', 'UTF8'), convert_to(lpad(i::text, 8, '0'), 'UTF8'),
                repeat('a', 64), lpad(to_hex(i), 32, '0'), repeat('b', 64), 'active',
                (SELECT observed + CAST(:delta AS bigint) FROM $clock), 86400, 120, NULL
            FROM generate_series(1, 20000) AS series(i)", ['delta' => $delta]);
        if ($count !== 20000) {
            throw new RuntimeException('Sparse fixture did not insert every active row.');
        }
        $store = new PostgresStore($fixture->connection(), $fixture->schema, 20000);
        $expected = [];
        for ($i = 0; $i < 12; ++$i) {
            $request = Request::fromPayload('sparse-unknown', sprintf('%03d', $i), 'input');
            $claim = $store->acquire($request, new Policy(600, 120));
            if (!$claim instanceof Claim || !$store->markUnknown($claim)) {
                throw new RuntimeException('Cannot prepare sparse unknown workload.');
            }
            $expected[] = $claim->attempt->id;
        }
        $driver->execute("ANALYZE $table");
        $started = hrtime(true);
        $first = $store->findUnknown(7);
        if (count($first) !== 7) {
            throw new RuntimeException('Sparse first page is incorrect.');
        }
        $second = $store->findUnknown(7, $first[6]->request);
        $ids = static fn (array $page): array => array_map(static fn ($attempt): string => $attempt->id, $page);
        if ($dense) {
            $activeIds = array_map(static fn (int $i): string => str_pad(dechex($i), 32, '0', STR_PAD_LEFT), range(1, 14));
            if ($ids([...$first, ...$second]) !== $activeIds) {
                throw new RuntimeException('Dense discovery omitted or reordered expired active attempts.');
            }
            $cursor = Request::fromPayload('sparse-active', '00019997', 'ignored cursor fingerprint');
            $boundary = $store->findUnknown(7, $cursor);
            $expectedBoundary = [
                ...array_map(static fn (int $i): string => str_pad(dechex($i), 32, '0', STR_PAD_LEFT), range(19998, 20000)),
                ...array_slice($expected, 0, 4),
            ];
            if ($ids($boundary) !== $expectedBoundary || count($boundary) !== 7) {
                throw new RuntimeException('Dense pagination did not merge both unresolved states.');
            }
            $tail = $store->findUnknown(100, $boundary[6]->request);
            if ($ids($tail) !== array_slice($expected, 4)) {
                throw new RuntimeException('Dense pagination omitted the explicit Unknown tail.');
            }
        } elseif ($ids([...$first, ...$second]) !== $expected) {
            throw new RuntimeException('Sparse discovery omitted or reordered attempts.');
        }
        $elapsed = (hrtime(true) - $started) / 1e6;
        $clockStatement = $driver->query("SELECT observed FROM $clock");
        try {
            $now = (int) $clockStatement->fetchColumn();
        } finally {
            $clockStatement->close();
        }
        $query = UnknownDiscoveryQuery::build($table, $now, 100, null);
        $explain = static function (string $sql, array $parameters) use ($driver): array {
            $statement = $driver->query('EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) ' . $sql, $parameters);
            try {
                return json_decode((string) $statement->fetchColumn(), true, 64, JSON_THROW_ON_ERROR);
            } finally {
                $statement->close();
            }
        };
        $plan = $explain($query['sql'], $query['parameters']);
        $previous = $explain("SELECT encode(scope, 'hex') AS scope_hex, encode(operation_key, 'hex') AS key_hex, fingerprint, attempt
            FROM ONLY $table WHERE state IN ('active', 'unknown') AND (state = 'unknown' OR deadline <= :now)
            ORDER BY scope, operation_key LIMIT 100", ['now' => $now]);
        return ['active' => $count, 'expired_active' => $dense ? $count : 0, 'unknown' => count($expected), 'discovery_ms' => $elapsed,
            'explain' => $plan, 'previous_query_explain' => $previous];
    } finally {
        $fixture->close();
    }
}

/** Measure index storage and write amplification on equivalent disposable schemas. */
function measureIndexMaintenance(bool $split): array
{
    $fixture = new Fixture();
    try {
        $driver = $fixture->driver();
        $table = $fixture->table();
        $schema = $fixture->schema;
        if (!$split) {
            $driver->execute('DROP INDEX "' . $schema . '"."idempotency_unknown_identity"');
            $driver->execute('DROP INDEX "' . $schema . '"."idempotency_active_deadline"');
        }
        $start = hrtime(true);
        $inserted = $driver->execute("INSERT INTO $table
            (scope, operation_key, fingerprint, attempt, token_hash, state, deadline, lease_seconds, retention_seconds, payload)
            SELECT convert_to('index-cost', 'UTF8'), convert_to(lpad(i::text, 8, '0'), 'UTF8'),
                repeat('a', 64), lpad(to_hex(i), 32, '0'), repeat('b', 64), 'active', 100, 60, 120, NULL
            FROM generate_series(1, 20000) AS series(i)");
        $insertMs = (hrtime(true) - $start) / 1e6;
        $start = hrtime(true);
        $unknown = $driver->execute("UPDATE $table SET state = 'unknown'
            WHERE operation_key <= convert_to('00010000', 'UTF8')");
        $settled = $driver->execute("UPDATE $table SET state = 'completed', token_hash = NULL,
            payload = decode('00ff', 'hex'), deadline = 220
            WHERE state = 'unknown'");
        $transitionMs = (hrtime(true) - $start) / 1e6;
        if ($inserted !== 20000 || $unknown !== 10000 || $settled !== 10000) {
            throw new RuntimeException('Index maintenance workload did not perform the expected transitions.');
        }
        $statement = $driver->query("SELECT c.relname AS name, pg_catalog.pg_relation_size(c.oid) AS bytes
            FROM pg_catalog.pg_index AS i JOIN pg_catalog.pg_class AS c ON c.oid = i.indexrelid
            WHERE i.indrelid = CAST(:table AS regclass) ORDER BY c.relname", ['table' => $table]);
        try {
            $sizes = [];
            foreach ($statement->fetchAll() as $row) {
                $sizes[$row['name']] = (int) $row['bytes'];
            }
        } finally {
            $statement->close();
        }
        return ['split_indexes' => $split, 'inserted' => $inserted, 'transitions' => $unknown + $settled,
            'insert_ms' => $insertMs, 'transition_ms' => $transitionMs,
            'index_bytes' => array_sum($sizes), 'indexes' => $sizes];
    } finally {
        $fixture->close();
    }
}

$fixture = new Fixture();
try {
    $single = summarizeWave(runWorkers($fixture, ['single-0']), 1);
    $parallel = summarizeWave(runWorkers($fixture, ['parallel-0', 'parallel-1', 'parallel-2', 'parallel-3']), 4);
    $large = runWorkers($fixture, ['payload'])['reports'][0];
    if (($large['payload_bytes'] ?? null) !== 16 * 1024 * 1024) {
        throw new RuntimeException('Large payload verification did not finish.');
    }

    $maximum = runWorkers($fixture, ['payload-max'])['reports'][0];
    if (($maximum['payload_bytes'] ?? null) !== 64 * 1024 * 1024) {
        throw new RuntimeException('Maximum payload verification did not finish.');
    }

    $password = getenv('IDEMPOTENCY_TEST_PASSWORD');
    $database = DedicatedDatabaseFactory::create((string) getenv('IDEMPOTENCY_TEST_DSN'),
        (string) (getenv('IDEMPOTENCY_TEST_USER') ?: 'idempotency_test'),
        $password === false ? null : $password, statementTimeoutMilliseconds: 20000);
    $store = new PostgresStore($database, $fixture->schema, 20000, maxBatchSize: 100);
    // Retain unresolved attempts and expire the 302 completed benchmark records.
    for ($i = 0; $i < 120; ++$i) {
        $request = Request::fromPayload('benchmark-unknown', sprintf('%03d', $i), 'input');
        $claim = $store->acquire($request, new Policy(600, 86400));
        if (!$claim instanceof Claim || !$store->markUnknown($claim)) {
            throw new RuntimeException('Could not prepare unresolved workload.');
        }
    }
    $fixture->advance(86401);
    $started = hrtime(true);
    $page = $store->findUnknown(100);
    if (count($page) !== 100) {
        throw new RuntimeException('Incorrect first page size.');
    }
    $next = $store->findUnknown(100, $page[99]->request);
    if (count($next) !== 20 || $store->findUnknown(100, $next[19]->request) !== []) {
        throw new RuntimeException('Incorrect final page or cursor.');
    }
    $discoveryMs = (hrtime(true) - $started) / 1e6;
    $started = hrtime(true);
    $removed = [];
    for ($i = 0; $i < 5; ++$i) {
        $removed[] = $store->pruneExpired(100);
    }
    $cleanupMs = (hrtime(true) - $started) / 1e6;
    if ($removed !== [100, 100, 100, 2, 0]
        || count($store->findUnknown(100)) !== 100) {
        throw new RuntimeException('Cleanup count or unresolved record count is incorrect.');
    }
    // Check exact unresolved identities, not merely the number of rows.
    $afterCleanup = $store->findUnknown(100);
    $afterCleanupNext = $store->findUnknown(100, $afterCleanup[99]->request);
    if (array_map(static fn ($attempt): string => $attempt->id, [...$page, ...$next])
        !== array_map(static fn ($attempt): string => $attempt->id, [...$afterCleanup, ...$afterCleanupNext])) {
        throw new RuntimeException('Cleanup changed an unresolved attempt.');
    }

    echo json_encode([
        'environment' => ['php' => PHP_VERSION, 'profile' => 'dedicated', 'workload' => 'acquire + complete + replay per independent key'],
        'single_worker' => $single, 'four_workers' => $parallel, 'large_payload' => $large,
        'maximum_payload' => $maximum,
        'large_payload_failure' => measureFailedPayload(),
        'borrowed_profile' => measureBorrowedProfile(),
        'sparse_discovery' => measureDiscovery(),
        'dense_discovery' => measureDiscovery(true),
        'index_maintenance' => ['original' => measureIndexMaintenance(false), 'split' => measureIndexMaintenance(true)],
        'maintenance' => ['discovered' => 120, 'discovery_ms' => $discoveryMs,
            'pruned' => array_sum($removed), 'cleanup_ms' => $cleanupMs],
    ], JSON_PRETTY_PRINT | JSON_THROW_ON_ERROR), PHP_EOL;
} finally {
    $fixture->close();
}
