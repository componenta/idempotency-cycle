<?php
declare(strict_types=1);

use Componenta\Idempotency\{Claim, Policy, Request};
use Componenta\Idempotency\Cycle\PostgresStore;
use Componenta\Idempotency\Cycle\Tests\Fixture;
use Componenta\Idempotency\Cycle\Tests\Support\Process;

require dirname(__DIR__) . '/vendor/autoload.php';

// This is a correctness-checked benchmark, not a timing-sensitive unit test.
// It only uses a random dedicated test schema; never point the fixture at production.
/** @return array{wall_ms:float,reports:list<array<string,mixed>>} */
function runWorkers(Fixture $fixture, array $workers): array
{
    $processes = [];
    try {
        foreach ($workers as $name) {
            $processes[] = $process = new Process([
                PHP_BINARY, '-d', $name === 'payload-max' ? 'memory_limit=512M' : 'memory_limit=256M',
                '-d', 'zend.exception_ignore_args=1',
                __DIR__ . '/benchmark-worker.php', $fixture->schema, $name,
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
            if (!is_array($report)) {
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

    $store = new PostgresStore($fixture->connection(), $fixture->schema, 20000, maxBatchSize: 100);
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
        'environment' => ['php' => PHP_VERSION, 'workload' => 'acquire + complete + replay per independent key'],
        'single_worker' => $single, 'four_workers' => $parallel, 'large_payload' => $large,
        'maximum_payload' => $maximum,
        'maintenance' => ['discovered' => 120, 'discovery_ms' => $discoveryMs,
            'pruned' => array_sum($removed), 'cleanup_ms' => $cleanupMs],
    ], JSON_PRETTY_PRINT | JSON_THROW_ON_ERROR), PHP_EOL;
} finally {
    $fixture->close();
}
