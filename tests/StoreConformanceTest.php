<?php
declare(strict_types=1);

namespace Componenta\Idempotency\Cycle\Tests;

use Componenta\Idempotency\{Attempt, Claim, Completed, Conflict, InProgress, MemoryStore, Policy, Request, Retryable, Unknown};
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\Group;
use PHPUnit\Framework\TestCase;
use Psr\Clock\ClockInterface;
use Random\Engine\Mt19937;
use Random\Randomizer;

/** Compare the real PostgreSQL adapter with the core's reference implementation. */
final class StoreConformanceTest extends TestCase
{
    /** @var list<array{Claim, Claim}> */
    private array $claims = [];

    /** @var array<string, string> */
    private array $attemptIds = [];

    /** @return iterable<string,array{int}> */
    public static function seeds(): iterable
    {
        yield 'original' => [0x1D3A];
        yield 'low' => [9];
        yield 'different' => [2026];
        yield 'large' => [314159];
    }

    public function testCoverageModelAgreesWithTheCoreReference(): void
    {
        $this->runSeededTransitions(0x1D3A, 500);
    }

    #[Group('extended-model')]
    #[DataProvider('seeds')]
    public function testSeededTransitionsAgreeWithTheCoreReference(int $seed): void
    {
        $this->runSeededTransitions($seed, 1000);
    }

    private function runSeededTransitions(int $seed, int $steps): void
    {
        $this->claims = [];
        $this->attemptIds = [];
        $fixture = new Fixture();
        try {
            // Pin database time ahead of wall time, so both stores use exactly
            // the same clock without sleeps or mocked PostgreSQL statements.
            $fixture->advance(86400);
            $statement = $fixture->driver()->query('SELECT observed FROM ' . $fixture->table('idempotency_clock'));
            try {
                $initial = (int) $statement->fetchColumn();
            } finally {
                $statement->close();
            }
            self::assertGreaterThan(0, $initial);
            $clock = new class ($initial) implements ClockInterface {
                public function __construct(public int $timestamp) {}
                public function now(): \DateTimeImmutable
                {
                    return new \DateTimeImmutable('@' . $this->timestamp);
                }
            };
            $memory = new MemoryStore($clock);
            $stores = [$fixture->store(), $fixture->store()];
            $random = new Randomizer(new Mt19937($seed));
            $requests = [];
            foreach (["\0", 'a', "a\0", "\xff"] as $scope) {
                foreach (["\0", 'k'] as $key) {
                    foreach (['first', 'second'] as $input) {
                        $requests[] = Request::fromPayload($scope, $key, $input);
                    }
                }
            }

            for ($step = 0; $step < $steps; ++$step) {
                $store = $stores[$random->getInt(0, 1)];
                $request = $requests[$random->getInt(0, count($requests) - 1)];
                $policy = new Policy($random->getInt(1, 15), $random->getInt(1, 25));
                $operation = $this->claims === [] ? 0 : $random->getInt(0, 14);
                $payload = $random->getInt(0, 3) === 0 ? '' : "\0\xff" . pack('N', $step);
                if ($operation <= 2) {
                    $this->assertStatus($memory->acquire($request, $policy), $store->acquire($request, $policy), $step);
                } elseif ($operation === 3) {
                    $delta = $random->getInt(1, 15);
                    $fixture->advance($delta);
                    $clock->timestamp += $delta;
                } elseif ($operation === 4) {
                    $limit = $random->getInt(1, 4);
                    // The reference lazily removes expired records; the SQL store
                    // leaves them for explicit pruning. Physical counts may differ.
                    $removed = $store->pruneExpired($limit);
                    self::assertGreaterThanOrEqual(0, $removed);
                    self::assertLessThanOrEqual($limit, $removed);
                    $memory->pruneExpired($limit);
                } elseif ($operation === 5) {
                    $limit = $random->getInt(1, 4);
                    $after = $random->getInt(0, 1) === 0 ? null : $request;
                    $expected = $memory->findUnknown($limit, $after);
                    $actual = $store->findUnknown($limit, $after);
                    self::assertCount(count($expected), $actual, 'Discovery at step ' . $step);
                    foreach ($expected as $index => $attempt) {
                        $this->assertAttempt($attempt, $actual[$index], $step);
                    }
                } else {
                    [$expected, $actual] = $this->claims[$random->getInt(0, count($this->claims) - 1)];
                    if ($operation === 6) {
                        self::assertSame($memory->renew($expected), $store->renew($actual), 'Renew at step ' . $step);
                    } elseif ($operation === 7) {
                        self::assertSame($memory->complete($expected, $payload), $store->complete($actual, $payload), 'Complete at step ' . $step);
                    } elseif ($operation === 8) {
                        self::assertSame($memory->markUnknown($expected), $store->markUnknown($actual), 'Unknown at step ' . $step);
                    } elseif ($operation === 9) {
                        self::assertSame($memory->abandon($expected), $store->abandon($actual), 'Abandon at step ' . $step);
                    } elseif ($operation === 10) {
                        self::assertSame($memory->resolveCompleted($expected->attempt, $payload),
                            $store->resolveCompleted($actual->attempt, $payload), 'Resolve completed at step ' . $step);
                    } elseif ($operation === 11) {
                        self::assertSame($memory->resolveRetryable($expected->attempt),
                            $store->resolveRetryable($actual->attempt), 'Resolve retryable at step ' . $step);
                    } elseif ($operation === 12) {
                        $forged = new Claim($actual->attempt, ($actual->token()[0] === '0' ? '1' : '0') . substr($actual->token(), 1));
                        self::assertFalse($store->complete($forged, $payload), 'Forged owner at step ' . $step);
                    } elseif ($operation === 13) {
                        // Exercise the newest claim as well as arbitrarily stale owners.
                        [$expected, $actual] = $this->claims[count($this->claims) - 1];
                        self::assertSame($memory->renew($expected), $store->renew($actual), 'Newest renewal at step ' . $step);
                    } else {
                        $this->assertStatus($memory->inspect($request), $store->inspect($request), $step);
                    }
                }

                // Compare externally visible state for every identity and both fingerprints
                // periodically; this also checks that cleanup never removes live/unknown work.
                if ($step % 10 === 0 || $step === $steps - 1) {
                    foreach ($requests as $candidate) {
                        $this->assertStatus($memory->inspect($candidate), $store->inspect($candidate), $step);
                    }
                }
            }
        } finally {
            $fixture->close();
        }
    }

    private function assertStatus(
        Claim|InProgress|Unknown|Completed|Conflict|Retryable|null $expected,
        Claim|InProgress|Unknown|Completed|Conflict|Retryable|null $actual,
        int $step,
    ): void {
        $message = 'State at step ' . $step;
        self::assertSame(get_debug_type($expected), get_debug_type($actual), $message);
        if ($expected instanceof Claim) {
            self::assertInstanceOf(Claim::class, $actual);
            self::assertEquals($expected->attempt->request, $actual->attempt->request, $message);
            self::assertArrayNotHasKey($expected->attempt->id, $this->attemptIds, $message);
            self::assertNotContains($actual->attempt->id, $this->attemptIds, $message);
            $this->attemptIds[$expected->attempt->id] = $actual->attempt->id;
            $this->claims[] = [$expected, $actual];
        } elseif ($expected instanceof Unknown) {
            self::assertInstanceOf(Unknown::class, $actual);
            $this->assertAttempt($expected->attempt, $actual->attempt, $step);
        } else {
            // Value objects have only the public status data (including deadlines
            // and exact result bytes); enum Conflict and null compare equally.
            self::assertEquals($expected, $actual, $message);
        }
    }

    private function assertAttempt(Attempt $expected, Attempt $actual, int $step): void
    {
        self::assertEquals($expected->request, $actual->request, 'Attempt request at step ' . $step);
        self::assertSame($this->attemptIds[$expected->id] ?? null, $actual->id, 'Attempt identity at step ' . $step);
    }
}
