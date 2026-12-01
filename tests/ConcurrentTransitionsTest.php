<?php
declare(strict_types=1);

namespace Componenta\Idempotency\Cycle\Tests;

use Componenta\Idempotency\{Claim, Completed, InProgress, Policy, Request, Unknown};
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

    /**
     * @param list<array<string,string>> $commands Test-only credentials go through stdin, not argv.
     * @return list<bool|string>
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
            foreach ($commands as $index => $command) {
                $process = proc_open([PHP_BINARY, __DIR__ . '/Support/transition-worker.php', $this->fixture->schema],
                    [0 => ['pipe', 'r'], 1 => ['pipe', 'w'], 2 => ['pipe', 'w']], $pipes);
                self::assertIsResource($process);
                $processes[$index] = [$process, $pipes];
                stream_set_timeout($pipes[1], 10);
                stream_set_timeout($pipes[2], 10);
                $line = fgets($pipes[1]);
                self::assertIsString($line);
                self::assertMatchesRegularExpression('/\A[1-9][0-9]*\n\z/', $line);
                $pids[] = (int) trim($line);
            }

            self::assertCount(2, $pids);
            self::assertNotSame($pids[0], $pids[1]);
            foreach ($processes as $index => [$process, $pipes]) {
                $message = json_encode($commands[$index], JSON_THROW_ON_ERROR) . "\n";
                self::assertSame(strlen($message), fwrite($pipes[0], $message));
                fclose($pipes[0]);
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
            foreach ($processes as $index => [$process, $pipes]) {
                $line = fgets($pipes[1]);
                self::assertIsString($line, 'Transition worker did not report a result.');
                $result = json_decode($line, true, 8, JSON_THROW_ON_ERROR);
                self::assertTrue(is_bool($result) || is_string($result));
                $exitDeadline = hrtime(true) + 5_000_000_000;
                do {
                    $status = proc_get_status($process);
                    if (!$status['running']) {
                        break;
                    }
                    usleep(10000);
                } while (hrtime(true) < $exitDeadline);
                self::assertFalse($status['running'], 'Transition worker did not exit.');
                $error = stream_get_contents($pipes[2]);
                self::assertSame(0, $status['exitcode'], (string) $error);
                fclose($pipes[1]);
                fclose($pipes[2]);
                proc_close($process);
                unset($processes[$index]);
                $results[] = $result;
            }
            return $results;
        } finally {
            if ($held && $holder->getTransactionLevel() > 0) {
                $holder->rollbackTransaction();
            }
            foreach ($processes as [$process, $pipes]) {
                if (proc_get_status($process)['running']) {
                    proc_terminate($process, 9);
                }
                foreach ($pipes as $pipe) {
                    if (is_resource($pipe)) {
                        fclose($pipe);
                    }
                }
                proc_close($process);
            }
        }
    }
}
