<?php
declare(strict_types=1);

namespace Componenta\Idempotency\Cycle\Tests;

use Componenta\Idempotency\{Claim, Completed, Conflict, InProgress, Policy, Request, Unknown};
use Componenta\Idempotency\Cycle\Tests\Support\Process;
use Cycle\Database\DatabaseInterface;
use PHPUnit\Framework\TestCase;

final class ConcurrentTransitionsTest extends TestCase
{
    private Fixture $fixture;

    protected function setUp(): void
    {
        $this->fixture = new Fixture();
    }

    protected function tearDown(): void
    {
        $this->fixture->close();
    }

    public function testWaitingForIdentityDoesNotHoldClockOrStorageTableLocks(): void
    {
        $this->fixture->advance(86400);
        $store = $this->fixture->store();
        $request = Request::fromPayload('concurrency', 'transition', 'body');
        $claim = $store->acquire($request, new Policy(2, 120));
        self::assertInstanceOf(Claim::class, $claim);

        $holder = $this->fixture->connection()->getDriver(DatabaseInterface::WRITE);
        self::assertTrue($holder->beginTransaction());
        $process = null;
        try {
            // Hold only the identity lock, as another operation can do before
            // acquiring its shared clock row. Use the actual namespace.
            $identity = 'componenta/idempotency:' . $this->fixture->schema . ':'
                . bin2hex($request->scope) . ':' . bin2hex($request->key);
            $holder->execute("SELECT pg_catalog.pg_advisory_xact_lock(
                pg_catalog.hashtextextended(CAST(:identity AS text) COLLATE \"C\", 0))", ['identity' => $identity]);
            $process = new Process([PHP_BINARY, __DIR__ . '/Support/transition-worker.php', $this->fixture->schema]);
            $pid = (int) trim($process->readLine());
            self::assertGreaterThan(0, $pid);
            $process->send(json_encode(['operation' => 'inspect', 'attempt' => $claim->attempt->id], JSON_THROW_ON_ERROR) . "\n");
            $deadline = hrtime(true) + 10_000_000_000;
            do {
                $statement = $this->fixture->driver()->query(
                    "SELECT count(*) FROM pg_catalog.pg_locks WHERE pid = :pid AND locktype = 'advisory' AND NOT granted",
                    ['pid' => $pid],
                );
                try {
                    $blocked = (int) $statement->fetchColumn();
                } finally {
                    $statement->close();
                }
                if ($blocked === 1) {
                    break;
                }
                usleep(10000);
            } while (hrtime(true) < $deadline);
            self::assertSame(1, $blocked, 'Worker must really be waiting for its advisory lock.');

            // It must not lock either storage relation while waiting. This is
            // also an explicit check against the former clock-first ordering.
            $statement = $this->fixture->driver()->query(
                "SELECT count(*) FROM pg_catalog.pg_locks
                    WHERE pid = :pid AND relation IN (CAST(:clock AS regclass), CAST(:records AS regclass))",
                ['pid' => $pid, 'clock' => $this->fixture->table('idempotency_clock'), 'records' => $this->fixture->table()],
            );
            try {
                self::assertSame(0, (int) $statement->fetchColumn());
            } finally {
                $statement->close();
            }
            $maintenance = new \Componenta\Idempotency\Cycle\PostgresStore(
                $this->fixture->connection(), $this->fixture->schema, 1000,
            );
            self::assertSame(0, $maintenance->pruneExpired());
            $this->fixture->advance(2);
            $other = Request::fromPayload('concurrency', 'independent', 'body');
            self::assertInstanceOf(Claim::class, $maintenance->acquire($other, new Policy(60, 120)));
            self::assertTrue($holder->commitTransaction());
            self::assertSame('unknown', json_decode($process->readFinalLine(), true, 8, JSON_THROW_ON_ERROR));
            self::assertInstanceOf(Unknown::class, $store->inspect($request));
        } finally {
            if ($holder->getTransactionLevel() > 0) {
                $holder->rollbackTransaction();
            }
            $process?->close();
        }
    }

    public function testWaitingOperationsObserveLeaseExpiryCommittedWhileTheyWait(): void
    {
        // Pin the logical clock well ahead of wall time; exact expiry is driven
        // by the transaction holding the clock row, not by a timing-sensitive sleep.
        $this->fixture->advance(86400);
        $store = $this->fixture->store();
        $request = Request::fromPayload('concurrency', 'transition', 'body');
        $claim = $store->acquire($request, new Policy(2, 120));
        self::assertInstanceOf(Claim::class, $claim);
        self::assertInstanceOf(InProgress::class, $store->inspect($request));

        $results = $this->runWhileClockLocked([
            ['operation' => 'inspect', 'attempt' => $claim->attempt->id],
            ['operation' => 'renew', 'attempt' => $claim->attempt->id, 'token' => $claim->token()],
        ], advanceSeconds: 2);
        self::assertSame(['unknown', false], $results);

        $unknown = $store->inspect($request);
        self::assertInstanceOf(Unknown::class, $unknown);
        self::assertSame($claim->attempt->id, $unknown->attempt->id);
        self::assertFalse($store->renew($claim));
        self::assertTrue($store->complete($claim, 'late definitive result'));
        $result = $store->inspect($request);
        self::assertInstanceOf(Completed::class, $result);
        self::assertSame('late definitive result', $result->payload);
    }

    public function testConcurrentOwnerCompletionAndRecoveryCannotOverwriteTheWinner(): void
    {
        $this->fixture->advance(86400);
        $store = $this->fixture->store();
        $request = Request::fromPayload('concurrency', 'transition', 'body');
        $claim = $store->acquire($request, new Policy(60, 120));
        self::assertInstanceOf(Claim::class, $claim);
        self::assertTrue($store->markUnknown($claim));
        self::assertInstanceOf(Unknown::class, $store->inspect($request));

        [$owner, $recovery] = $this->runWhileClockLocked([
            ['operation' => 'complete', 'attempt' => $claim->attempt->id, 'token' => $claim->token()],
            ['operation' => 'resolve', 'attempt' => $claim->attempt->id],
        ]);
        self::assertIsBool($owner);
        self::assertIsBool($recovery);
        self::assertNotSame($owner, $recovery, 'Exactly one settlement must succeed.');

        $result = $store->inspect($request);
        self::assertInstanceOf(Completed::class, $result);
        self::assertSame($owner ? 'owner-result' : 'recovery-result', $result->payload);
        self::assertFalse($store->complete($claim, 'stale owner'));
        self::assertFalse($store->resolveCompleted($claim->attempt, 'stale recovery'));
        self::assertEquals($result, $store->inspect($request));
    }

    public function testPruningAtRetentionBoundaryCannotDeleteConcurrentReplacement(): void
    {
        $this->fixture->advance(86400);
        $store = $this->fixture->store();
        $request = Request::fromPayload('concurrency', 'transition', 'body');
        $replacement = Request::fromPayload('concurrency', 'transition', 'replacement');
        $claim = $store->acquire($request, new Policy(60, 2));
        self::assertInstanceOf(Claim::class, $claim);
        self::assertTrue($store->complete($claim, 'previous result'));
        self::assertInstanceOf(Completed::class, $store->inspect($request));

        [$pruned, $acquired] = $this->runWhileClockLocked([
            ['operation' => 'prune', 'attempt' => $claim->attempt->id],
            ['operation' => 'acquire', 'attempt' => $claim->attempt->id, 'input' => 'replacement'],
        ], advanceSeconds: 2);
        // Either prune removes the old row first or the acquire replaces it
        // first. The new active incarnation must survive both serializations.
        self::assertContains($pruned, [0, 1]);
        self::assertSame('claim', $acquired);
        self::assertSame(Conflict::FingerprintMismatch, $store->inspect($request));
        self::assertInstanceOf(InProgress::class, $store->inspect($replacement));
        self::assertFalse($store->complete($claim, 'stale result'));
        self::assertSame(0, $store->pruneExpired());
        $this->fixture->advance(60);
        $unknown = $store->inspect($replacement);
        self::assertInstanceOf(Unknown::class, $unknown);
        self::assertNotSame($claim->attempt->id, $unknown->attempt->id);
        self::assertTrue($store->resolveCompleted($unknown->attempt, 'replacement result'));
        $result = $store->inspect($replacement);
        self::assertInstanceOf(Completed::class, $result);
        self::assertSame('replacement result', $result->payload);
    }

    public function testCompetingFingerprintsAtRetentionBoundaryHaveExactlyOneWinner(): void
    {
        $this->fixture->advance(86400);
        $store = $this->fixture->store();
        $request = Request::fromPayload('concurrency', 'transition', 'body');
        $first = Request::fromPayload('concurrency', 'transition', 'first');
        $second = Request::fromPayload('concurrency', 'transition', 'second');
        $claim = $store->acquire($request, new Policy(60, 2));
        self::assertInstanceOf(Claim::class, $claim);
        self::assertTrue($store->complete($claim, 'old'));

        $results = $this->runWhileClockLocked([
            ['operation' => 'acquire', 'attempt' => $claim->attempt->id, 'input' => 'first'],
            ['operation' => 'acquire', 'attempt' => $claim->attempt->id, 'input' => 'second'],
        ], advanceSeconds: 2);
        self::assertContains($results, [['claim', 'conflict'], ['conflict', 'claim']]);
        [$winner, $loser] = $results[0] === 'claim' ? [$first, $second] : [$second, $first];
        self::assertInstanceOf(InProgress::class, $store->inspect($winner));
        self::assertSame(Conflict::FingerprintMismatch, $store->inspect($loser));
        self::assertSame(Conflict::FingerprintMismatch, $store->inspect($request));
        self::assertFalse($store->renew($claim));
        self::assertFalse($store->complete($claim, 'stale'));
        self::assertSame(0, $store->pruneExpired());
    }

    /**
     * @param list<array<string,string>> $commands Test-only credentials go through stdin, not argv.
     * @return list<bool|int|string>
     */
    private function runWhileClockLocked(#[\SensitiveParameter] array $commands, int $advanceSeconds = 0): array
    {
        $processes = [];
        $holder = $this->fixture->connection()->getDriver(DatabaseInterface::WRITE);
        self::assertTrue($holder->beginTransaction());
        $held = true;
        try {
            $clock = $this->fixture->table('idempotency_clock');
            self::assertSame(1, $holder->execute("UPDATE $clock SET observed = observed"));
            $pids = [];
            foreach (array_keys($commands) as $index) {
                $process = new Process([PHP_BINARY, __DIR__ . '/Support/transition-worker.php', $this->fixture->schema]);
                $processes[$index] = $process;
                $line = $process->readLine();
                self::assertMatchesRegularExpression('/\A[1-9][0-9]*\n\z/', $line);
                $pids[] = (int) trim($line);
            }

            self::assertCount(2, $pids);
            self::assertNotSame($pids[0], $pids[1]);
            foreach ($processes as $index => $process) {
                $process->send(json_encode($commands[$index], JSON_THROW_ON_ERROR) . "\n");
            }

            // Both database sessions must be blocked before changing the clock.
            // Poll an independent session; no application operation is allowed to
            // finish before the lock barrier is released.
            $deadline = hrtime(true) + 10_000_000_000;
            do {
                $statement = $this->fixture->driver()->query(
                    "SELECT count(*) FROM pg_catalog.pg_stat_activity
                     WHERE pid IN (:first, :second) AND wait_event_type = 'Lock'",
                    ['first' => $pids[0], 'second' => $pids[1]],
                );
                try {
                    $blocked = (int) $statement->fetchColumn();
                } finally {
                    $statement->close();
                }
                if ($blocked === 2) {
                    break;
                }
                usleep(10000);
            } while (hrtime(true) < $deadline);
            self::assertSame(2, $blocked, 'Both transitions must reach the database lock barrier.');

            if ($advanceSeconds > 0) {
                self::assertSame(1, $holder->execute("UPDATE $clock SET observed = observed + :seconds",
                    ['seconds' => $advanceSeconds]));
            }
            self::assertTrue($holder->commitTransaction());
            $held = false;

            $results = [];
            foreach ($processes as $index => $process) {
                $result = json_decode($process->readLine(), true, 8, JSON_THROW_ON_ERROR);
                self::assertTrue(is_bool($result) || is_int($result) || is_string($result));
                $process->waitForSuccess();
                $process->close();
                unset($processes[$index]);
                $results[] = $result;
            }
            return $results;
        } finally {
            if ($held && $holder->getTransactionLevel() > 0) {
                $holder->rollbackTransaction();
            }
            foreach ($processes as $process) {
                $process->close();
            }
        }
    }
}
