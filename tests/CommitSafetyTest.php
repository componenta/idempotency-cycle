<?php
declare(strict_types=1);

namespace Componenta\Idempotency\Cycle\Tests;

use Componenta\Idempotency\{Claim, Completed, Executor, InProgress, Policy, Request, StoreException};
use Componenta\Idempotency\Cycle\PostgresStore;
use Cycle\Database\DatabaseInterface;
use Cycle\Database\Driver\DriverInterface;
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

    /** @param callable(DriverInterface):bool $commit
     * @return array{PostgresStore, DatabaseInterface}
     */
    private function interceptCommit(callable $commit): array
    {
        $real = $this->fixture->connection()->getDriver(DatabaseInterface::WRITE);
        $driver = $this->createMock(DriverInterface::class);
        $driver->method('getType')->willReturn('Postgres');
        $driver->method('isReadonly')->willReturn(false);
        $driver->method('getTransactionLevel')->willReturnCallback($real->getTransactionLevel(...));
        $driver->method('beginTransaction')->willReturnCallback($real->beginTransaction(...));
        $driver->method('rollbackTransaction')->willReturnCallback($real->rollbackTransaction(...));
        $driver->method('query')->willReturnCallback($real->query(...));
        $driver->method('execute')->willReturnCallback($real->execute(...));
        $driver->expects(self::once())->method('commitTransaction')->willReturnCallback(static fn (): bool => $commit($real));
        $database = $this->createMock(DatabaseInterface::class);
        $database->method('getDriver')->with(DatabaseInterface::WRITE)->willReturn($driver);
        return [new PostgresStore($database, $this->fixture->schema), $database];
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
