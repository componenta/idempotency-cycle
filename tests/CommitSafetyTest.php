<?php
declare(strict_types=1);

namespace Componenta\Idempotency\Cycle\Tests;

use Componenta\Idempotency\{Claim, Completed, Executor, InProgress, Policy, Request, StoreException, Unknown};
use Componenta\Idempotency\Cycle\PostgresStore;
use Componenta\Idempotency\Cycle\Internal\TransactionFailure;
use Cycle\Database\DatabaseInterface;
use Cycle\Database\Driver\DriverInterface;
use Cycle\Database\StatementInterface;
use PHPUnit\Framework\TestCase;

final class CommitSafetyTest extends TestCase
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

    public function testLeaseCanExpireBeforeCommitAcknowledgementWithoutGrantingAnotherClaim(): void
    {
        $this->fixture->advance(86400);
        $request = Request::fromPayload('faults', 'expired-before-claim-ack', 'body');
        [$store] = $this->interceptCommit(function (DriverInterface $real): bool {
            self::assertTrue($real->commitTransaction());
            // Simulate acknowledgement delay deterministically: advance the
            // authoritative clock after the physical commit but before returning.
            $this->fixture->advance(2);
            return true;
        });
        $claim = $store->acquire($request, new Policy(2, 120));
        self::assertInstanceOf(Claim::class, $claim);
        $fresh = $this->fixture->store();
        $observed = $fresh->acquire($request, new Policy(60, 120));
        self::assertInstanceOf(Unknown::class, $observed);
        self::assertEquals($claim->attempt, $observed->attempt);
        self::assertFalse($fresh->renew($claim));
        self::assertTrue($fresh->complete($claim, 'definitive result'));
        $result = $fresh->inspect($request);
        self::assertInstanceOf(Completed::class, $result);
        self::assertSame('definitive result', $result->payload);
    }

    public function testRetentionIsMeasuredFromSettlementSampleNotCommitAcknowledgement(): void
    {
        $this->fixture->advance(86400);
        $fresh = $this->fixture->store();
        $request = Request::fromPayload('faults', 'expired-before-settlement-ack', 'body');
        $claim = $fresh->acquire($request, new Policy(60, 2));
        self::assertInstanceOf(Claim::class, $claim);
        [$store] = $this->interceptCommit(function (DriverInterface $real): bool {
            self::assertTrue($real->commitTransaction());
            $this->fixture->advance(2);
            return true;
        });
        self::assertTrue($store->complete($claim, 'definitive result'));
        self::assertNull($fresh->inspect($request));
        $replacement = $fresh->acquire($request, new Policy(60, 120));
        self::assertInstanceOf(Claim::class, $replacement);
        self::assertNotSame($claim->attempt->id, $replacement->attempt->id);
        self::assertFalse($fresh->complete($claim, 'stale result'));
        self::assertTrue($fresh->complete($replacement, 'new result'));
    }

    public function testFalseCommitAcknowledgementNeverGrantsClaim(): void
    {
        $request = Request::fromPayload('faults', 'false-ack', 'body');
        $rolledBack = false;
        [$store, $database] = $this->interceptCommit(static function (DriverInterface $real) use (&$rolledBack): bool {
            if (!$real->rollbackTransaction()) {
                throw new \RuntimeException('Test could not roll back the real transaction.');
            }
            $rolledBack = true;
            return true;
        });
        $this->assertNoExecution($store, $request);
        self::assertTrue($rolledBack, 'The false acknowledgement must follow an actual rollback.');
        self::assertNull($this->fixture->store()->inspect($request));
        self::assertInstanceOf(Claim::class, $this->fixture->store()->acquire($request, new Policy(60, 120)));
        $this->expectException(StoreException::class);
        $this->expectExceptionMessage('Discard this physical write driver');
        (new PostgresStore($database, $this->fixture->schema))->inspect($request);
    }

    public function testLostAcknowledgementDoesNotInvokeCallbackOrStealCommittedClaim(): void
    {
        $request = Request::fromPayload('faults', 'lost-ack', 'body');
        [$store] = $this->interceptCommit(static function (DriverInterface $real): bool {
            if (!$real->commitTransaction()) {
                throw new \RuntimeException('Test could not commit the real transaction.');
            }
            throw new \RuntimeException('Simulated loss of commit acknowledgement.');
        });
        $this->assertNoExecution($store, $request);
        $fresh = $this->fixture->store();
        self::assertInstanceOf(InProgress::class, $fresh->inspect($request));
        self::assertInstanceOf(InProgress::class, $fresh->acquire($request, new Policy(60, 120)));
    }

    public function testLostCompletionAcknowledgementPreservesCommittedResult(): void
    {
        $request = Request::fromPayload('faults', 'complete-ack', 'body');
        $claim = $this->fixture->store()->acquire($request, new Policy(60, 120));
        self::assertInstanceOf(Claim::class, $claim);
        [$store] = $this->interceptCommit(static function (DriverInterface $real): bool {
            if (!$real->commitTransaction()) {
                throw new \RuntimeException('Test could not commit the real transaction.');
            }
            throw new \RuntimeException('Simulated loss of completion acknowledgement.');
        });
        try {
            $store->complete($claim, "\0saved");
            self::fail('Unacknowledged completion was reported as successful.');
        } catch (StoreException) {
            $fresh = $this->fixture->store();
            self::assertFalse($fresh->markUnknown($claim));
            $result = $fresh->inspect($request);
            self::assertInstanceOf(Completed::class, $result);
            self::assertSame("\0saved", $result->payload);
        }
    }

    public function testBackendTerminatedBeforeCommitLeavesNoClaim(): void
    {
        $request = Request::fromPayload('faults', 'terminated-before-commit', 'body');
        $terminated = false;
        [$store] = $this->interceptCommit(function (DriverInterface $real) use (&$terminated): bool {
            $this->terminateBackend($this->backendPid($real));
            $terminated = true;
            return $real->commitTransaction();
        });
        $this->assertNoExecution($store, $request);
        self::assertTrue($terminated, 'The fault injection must actually terminate the backend.');
        $fresh = $this->fixture->store();
        self::assertNull($fresh->inspect($request));
        self::assertInstanceOf(Claim::class, $fresh->acquire($request, new Policy(60, 120)));
    }

    public function testBackendTerminatedAfterCommitDoesNotReleaseUnconfirmedClaim(): void
    {
        $request = Request::fromPayload('faults', 'terminated-after-commit', 'body');
        $terminated = false;
        [$store] = $this->interceptCommit(function (DriverInterface $real) use (&$terminated): bool {
            $pid = $this->backendPid($real);
            self::assertTrue($real->commitTransaction());
            $this->terminateBackend($pid);
            $terminated = true;
            return true;
        });
        $this->assertNoExecution($store, $request);
        self::assertTrue($terminated, 'The fault injection must actually terminate the backend.');
        $fresh = $this->fixture->store();
        self::assertInstanceOf(InProgress::class, $fresh->inspect($request));
        self::assertInstanceOf(InProgress::class, $fresh->acquire($request, new Policy(60, 120)));
    }

    public function testConfirmationStatementTimeoutNeverReleasesCommittedClaim(): void
    {
        $request = Request::fromPayload('faults', 'confirmation-timeout', 'body');
        $committed = false;
        $confirmationAttempted = false;
        [$store, $database, $real] = $this->interceptCommit(
            static function (DriverInterface $driver) use (&$committed): bool {
                self::assertTrue($driver->commitTransaction());
                $committed = true;
                // The transaction-local timeout is gone. Simulate a finite
                // session baseline supplied by the dedicated runtime role.
                $driver->execute("SET statement_timeout = '100ms'");
                return true;
            },
            query: static function (DriverInterface $driver, string $sql, array $parameters) use (&$confirmationAttempted): StatementInterface {
                if (str_contains($sql, 'pg_catalog.pg_xact_status')) {
                    $confirmationAttempted = true;
                    // Real server cancellation, not a synthesized driver error.
                    $sql .= ', pg_catalog.pg_sleep(1) AS delayed_confirmation';
                }
                return $driver->query($sql, $parameters);
            },
        );
        $calls = 0;
        try {
            (new Executor($store, new Policy(60, 120)))->execute($request, static function () use (&$calls): string {
                ++$calls;
                return 'must not execute';
            });
            self::fail('Timed out confirmation incorrectly released the claim.');
        } catch (TransactionFailure $error) {
            self::assertStringContainsString('SQLSTATE 57014', $error->getPrevious()->getMessage());
        }
        self::assertTrue($committed);
        self::assertTrue($confirmationAttempted);
        self::assertSame(0, $calls);
        self::assertFalse($real->isConnected());
        self::assertSame(0, $real->getTransactionLevel());
        $fresh = $this->fixture->store();
        self::assertInstanceOf(InProgress::class, $fresh->inspect($request));
        self::assertInstanceOf(InProgress::class, $fresh->acquire($request, new Policy(60, 120)));
        $this->expectException(StoreException::class);
        $this->expectExceptionMessage('Discard this physical write driver');
        (new PostgresStore($database, $this->fixture->schema))->inspect($request);
    }

    public function testUnconfirmedCommitDisconnectsTheStillOpenOwnedSession(): void
    {
        $request = Request::fromPayload('faults', 'open-commit', 'body');
        [$store, $database, $real] = $this->interceptCommit(static function (DriverInterface $real): bool {
            self::assertSame(1, $real->getTransactionLevel());
            self::assertTrue($real->isConnected());
            // Neither COMMIT nor ROLLBACK was sent: the clock lock is still held.
            return false;
        });
        $this->assertNoExecution($store, $request);
        self::assertFalse($real->isConnected());
        self::assertSame(0, $real->getTransactionLevel());

        $fresh = new PostgresStore($this->fixture->connection(), $this->fixture->schema, 1000);
        self::assertNull($fresh->inspect($request));
        self::assertInstanceOf(Claim::class, $fresh->acquire($request, new Policy(60, 120)));

        $this->expectException(StoreException::class);
        $this->expectExceptionMessage('Discard this physical write driver');
        (new PostgresStore($database, $this->fixture->schema))->inspect($request);
    }

    public function testUnconfirmedRollbackDisconnectsAndPreservesTheOriginalFailure(): void
    {
        $this->fixture->advance(86400);
        $request = Request::fromPayload('faults', 'open-rollback', 'body');
        $fresh = $this->fixture->store();
        $claim = $fresh->acquire($request, new Policy(60, 120));
        self::assertInstanceOf(Claim::class, $claim);
        [$store, $database, $real] = $this->interceptCommit(
            static fn (DriverInterface $driver): bool => throw new \LogicException('COMMIT must not be attempted.'),
            static function (DriverInterface $driver): bool {
                self::assertSame(1, $driver->getTransactionLevel());
                throw new \RuntimeException('Injected rollback failure before sending ROLLBACK.');
            },
            maxPayloadBytes: 0,
            expectCommit: false,
        );
        try {
            $store->complete($claim, 'exceeds the limit');
            self::fail('The failed rollback was not reported.');
        } catch (TransactionFailure $error) {
            self::assertStringContainsString('Rollback unconfirmed', $error->getMessage());
            self::assertInstanceOf(StoreException::class, $error->getPrevious());
            self::assertStringContainsString('payload limit', $error->getPrevious()->getMessage());
            self::assertInstanceOf(\RuntimeException::class, $error->rollbackFailure);
            self::assertStringContainsString('Injected rollback failure', $error->rollbackFailure->getMessage());
            self::assertNull($error->disconnectFailure);
        }
        self::assertFalse($real->isConnected());
        self::assertSame(0, $real->getTransactionLevel());
        self::assertInstanceOf(InProgress::class, $fresh->inspect($request));
        self::assertTrue($fresh->complete($claim, 'verified'));
        $result = $fresh->inspect($request);
        self::assertInstanceOf(Completed::class, $result);
        self::assertSame('verified', $result->payload);

        $this->expectException(StoreException::class);
        $this->expectExceptionMessage('Discard this physical write driver');
        (new PostgresStore($database, $this->fixture->schema))->inspect($request);
    }

    public function testDedicatedDriverDoesNotReconnectAnOutsideTransactionQuery(): void
    {
        $driver = $this->fixture->dedicatedConnection()->getDriver(DatabaseInterface::WRITE);
        $pid = $this->backendPid($driver);
        $this->terminateBackend($pid);
        try {
            $statement = $driver->query('SELECT pg_backend_pid()');
            try {
                self::fail('Dedicated driver silently reconnected after backend loss.');
            } finally {
                $statement->close();
            }
        } catch (\Cycle\Database\Exception\DBALException) {
            self::assertSame(0, $driver->getTransactionLevel());
        }
    }

    private function backendPid(DriverInterface $driver): int
    {
        $statement = $driver->query('SELECT pg_backend_pid()');
        try {
            $pid = (int) $statement->fetchColumn();
            self::assertGreaterThan(0, $pid);
            return $pid;
        } finally {
            $statement->close();
        }
    }

    private function terminateBackend(int $pid): void
    {
        $statement = $this->fixture->driver()->query(
            'SELECT CASE WHEN pg_terminate_backend(:pid, 5000) THEN 1 ELSE 0 END',
            ['pid' => $pid],
        );
        try {
            self::assertSame(1, (int) $statement->fetchColumn());
        } finally {
            $statement->close();
        }
    }

    public function testContendedClockLockFailsClosedAndConnectionRemainsUsableAfterRollback(): void
    {
        $request = Request::fromPayload('faults', 'lock-timeout', 'body');
        $holder = $this->fixture->connection()->getDriver(DatabaseInterface::WRITE);
        $store = new PostgresStore($this->fixture->connection(), $this->fixture->schema, 100);
        self::assertTrue($holder->beginTransaction());
        try {
            $holder->execute('UPDATE ' . $this->fixture->table('idempotency_clock') . ' SET observed = observed');
            $this->assertNoExecution($store, $request);
        } finally {
            $holder->rollbackTransaction();
        }
        self::assertNull($store->inspect($request));
        self::assertInstanceOf(Claim::class, $store->acquire($request, new Policy(60, 120)));
    }

    public function testTransitionWithNoAffectedRowRollsBackAndCanBeRetried(): void
    {
        $request = Request::fromPayload('faults', 'missing-update', 'body');
        $owner = $this->fixture->store();
        $claim = $owner->acquire($request, new Policy(60, 120));
        self::assertInstanceOf(Claim::class, $claim);
        $table = $this->fixture->table('idempotency_records');
        [$intercepted] = $this->interceptCommit(
            static fn (DriverInterface $driver): bool => $driver->commitTransaction(),
            expectCommit: false,
            execute: static fn (DriverInterface $driver, string $sql, array $parameters): int =>
                str_starts_with($sql, "UPDATE ONLY $table SET state = :state, deadline = :deadline")
                    ? 0 : $driver->execute($sql, $parameters),
        );

        try {
            $intercepted->markUnknown($claim);
            self::fail('A transition without an updated row succeeded.');
        } catch (StoreException $failure) {
            self::assertSame('Expected exactly one changed record.', $failure->getMessage());
        }
        self::assertInstanceOf(\Componenta\Idempotency\InProgress::class, $owner->inspect($request));
        self::assertTrue($owner->markUnknown($claim));
        self::assertInstanceOf(\Componenta\Idempotency\Unknown::class, $owner->inspect($request));
    }

    /** @param callable(DriverInterface):bool $commit
     * @param (callable(DriverInterface):bool)|null $rollback
     * @param (callable(DriverInterface,string,array<string,mixed>):StatementInterface)|null $query
     * @param (callable(DriverInterface,string,array<string,mixed>):int)|null $execute
     * @return array{PostgresStore, DatabaseInterface, DriverInterface}
     */
    private function interceptCommit(
        callable $commit,
        ?callable $rollback = null,
        int $maxPayloadBytes = 16777216,
        bool $expectCommit = true,
        ?callable $query = null,
        ?callable $execute = null,
    ): array {
        $real = $this->fixture->connection()->getDriver(DatabaseInterface::WRITE);
        $driver = $this->createMock(DriverInterface::class);
        $driver->method('getType')->willReturn('Postgres');
        $driver->method('isReadonly')->willReturn(false);
        $driver->method('getTransactionLevel')->willReturnCallback($real->getTransactionLevel(...));
        $driver->method('beginTransaction')->willReturnCallback($real->beginTransaction(...));
        if ($rollback === null) {
            $driver->method('rollbackTransaction')->willReturnCallback($real->rollbackTransaction(...));
        } else {
            $driver->expects(self::once())->method('rollbackTransaction')->willReturnCallback(static fn (): bool => $rollback($real));
        }
        $driver->method('disconnect')->willReturnCallback($real->disconnect(...));
        $driver->method('isConnected')->willReturnCallback($real->isConnected(...));
        $driver->method('query')->willReturnCallback($query === null
            ? $real->query(...)
            : static fn (string $sql, array $parameters = []): StatementInterface => $query($real, $sql, $parameters));
        $driver->method('execute')->willReturnCallback($execute === null
            ? $real->execute(...)
            : static fn (string $sql, array $parameters = []): int => $execute($real, $sql, $parameters));
        $driver->expects($expectCommit ? self::once() : self::never())->method('commitTransaction')
            ->willReturnCallback(static fn (): bool => $commit($real));
        $database = $this->createMock(DatabaseInterface::class);
        $database->expects(self::atLeastOnce())->method('getDriver')->with(DatabaseInterface::WRITE)->willReturn($driver);
        return [new PostgresStore($database, $this->fixture->schema, maxPayloadBytes: $maxPayloadBytes), $database, $real];
    }

    private function assertNoExecution(PostgresStore $store, Request $request): void
    {
        $executions = 0;
        $executor = new Executor($store, new Policy(60, 120));
        try {
            $executor->execute($request, static function () use (&$executions): string {
                ++$executions;
                return 'must not run';
            });
            self::fail('Failed claim incorrectly released execution.');
        } catch (StoreException) {
            self::assertSame(0, $executions);
        }
    }
}
