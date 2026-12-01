<?php
declare(strict_types=1);

namespace Componenta\Idempotency\Cycle\Tests;

use Componenta\Idempotency\Cycle\Internal\{Connection, TransactionFailure};
use Componenta\Idempotency\StoreException;
use Cycle\Database\DatabaseInterface;
use Cycle\Database\Driver\DriverInterface;
use Cycle\Database\StatementInterface;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/** Transaction boundary checks without a database; real database tests cover physical effects. */
final class ConnectionFailureTest extends TestCase
{
    /** @return iterable<string,array{bool}> */
    public static function ownershipFailures(): iterable
    {
        yield 'level check throws' => [true];
        yield 'level check returns wrong level' => [false];
    }

    #[DataProvider('ownershipFailures')]
    public function testUnconfirmedPostBeginOwnershipNeverRollsBackOrDisconnects(bool $throws): void
    {
        $driver = $this->createMock(DriverInterface::class);
        $driver->method('getType')->willReturn('Postgres');
        $driver->method('isReadonly')->willReturn(false);
        $reads = 0;
        $primary = new \RuntimeException('The transaction level is unavailable.');
        $driver->expects(self::exactly(2))->method('getTransactionLevel')
            ->willReturnCallback(static function () use (&$reads, $throws, $primary): int {
                if (++$reads === 1) {
                    return 0;
                }
                if ($throws) {
                    throw $primary;
                }
                return 2;
            });
        $driver->expects(self::once())->method('beginTransaction')->willReturn(true);
        foreach (['query', 'execute', 'commitTransaction', 'rollbackTransaction', 'disconnect'] as $method) {
            $driver->expects(self::never())->method($method);
        }
        $database = $this->database($driver);
        try {
            (new Connection($database, 'audit', 1000))->transaction(
                static fn () => self::fail('Operation invoked without confirmed ownership.'),
            );
            self::fail('Unconfirmed BEGIN was accepted.');
        } catch (TransactionFailure $error) {
            if ($throws) {
                self::assertSame($primary, $error->getPrevious());
            } else {
                self::assertInstanceOf(StoreException::class, $error->getPrevious());
            }
            self::assertNull($error->rollbackFailure);
            self::assertNull($error->disconnectFailure);
        }
        $this->expectException(StoreException::class);
        $this->expectExceptionMessage('Discard this physical write driver');
        (new Connection($database, 'audit', 1000))->transaction(
            static fn () => self::fail('Quarantined driver was reused.'),
        );
    }

    /** @return iterable<string,array{bool,int,bool}> */
    public static function disconnectOutcomes(): iterable
    {
        yield 'clean disconnection' => [false, 0, false];
        yield 'still connected' => [true, 0, true];
        yield 'invalid remaining transaction level' => [false, 1, true];
        yield 'both indicators invalid' => [true, 1, true];
    }

    #[DataProvider('disconnectOutcomes')]
    public function testUnconfirmedCommitChecksDisconnectionPostconditions(
        bool $connected,
        int $remainingLevel,
        bool $cleanupFailed,
    ): void {
        $level = 0;
        $driver = $this->createMock(DriverInterface::class);
        $driver->method('getType')->willReturn('Postgres');
        $driver->method('isReadonly')->willReturn(false);
        $driver->method('getTransactionLevel')->willReturnCallback(static function () use (&$level): int {
            return $level;
        });
        $driver->expects(self::once())->method('beginTransaction')->willReturnCallback(static function () use (&$level): bool {
            $level = 1;
            return true;
        });
        $driver->method('execute')->willReturn(0);
        $statement = $this->createMock(StatementInterface::class);
        $statement->expects(self::once())->method('fetch')->willReturn([
            'commit_mode' => 'on',
            'xid' => '123',
            'pid' => 42,
            'version' => 160000,
            'fsync' => 'on',
            'full_page_writes' => 'on',
        ]);
        $statement->expects(self::once())->method('close');
        $driver->expects(self::once())->method('query')->willReturn($statement);
        $driver->expects(self::once())->method('commitTransaction')->willReturn(false);
        $driver->expects(self::never())->method('rollbackTransaction');
        $driver->expects(self::once())->method('disconnect')->willReturnCallback(static function () use (&$level, $remainingLevel): void {
            $level = $remainingLevel;
        });
        $driver->expects(self::once())->method('isConnected')->willReturn($connected);
        $database = $this->database($driver);
        $operations = 0;
        try {
            (new Connection($database, 'audit', 1000))->transaction(static function () use (&$operations): string {
                ++$operations;
                return 'unconfirmed result';
            });
            self::fail('An unconfirmed commit returned a successful result.');
        } catch (TransactionFailure $error) {
            self::assertSame(1, $operations);
            self::assertInstanceOf(StoreException::class, $error->getPrevious());
            self::assertStringContainsString('confirm commit', $error->getPrevious()->getMessage());
            self::assertNull($error->rollbackFailure);
            if ($cleanupFailed) {
                self::assertInstanceOf(StoreException::class, $error->disconnectFailure);
                self::assertStringContainsString('confirm disconnection', $error->disconnectFailure->getMessage());
            } else {
                self::assertNull($error->disconnectFailure);
            }
        }
        $this->expectException(StoreException::class);
        $this->expectExceptionMessage('Discard this physical write driver');
        (new Connection($database, 'audit', 1000))->transaction(
            static fn () => self::fail('Quarantined driver was reused.'),
        );
    }

    /** @return iterable<string,array{int}> */
    public static function changedLevels(): iterable
    {
        yield 'transaction vanished' => [0];
        yield 'unexpected nested transaction' => [2];
    }

    #[DataProvider('changedLevels')]
    public function testChangedBoundaryAfterOperationQuarantinesWithoutCommitting(int $changedLevel): void
    {
        $level = 0;
        $driver = $this->createMock(DriverInterface::class);
        $driver->method('getType')->willReturn('Postgres');
        $driver->method('isReadonly')->willReturn(false);
        $driver->method('getTransactionLevel')->willReturnCallback(static function () use (&$level): int {
            return $level;
        });
        $driver->expects(self::once())->method('beginTransaction')->willReturnCallback(static function () use (&$level): bool {
            $level = 1;
            return true;
        });
        $driver->method('execute')->willReturn(0);
        $statement = $this->createMock(StatementInterface::class);
        $statement->expects(self::once())->method('fetch')->willReturn([
            'commit_mode' => 'on', 'xid' => '123', 'pid' => 42,
            'version' => 160000, 'fsync' => 'on', 'full_page_writes' => 'on',
        ]);
        $statement->expects(self::once())->method('close');
        $driver->expects(self::once())->method('query')->willReturn($statement);
        $driver->expects(self::never())->method('commitTransaction');
        $driver->expects(self::never())->method('rollbackTransaction');
        $driver->expects(self::once())->method('disconnect')->willReturnCallback(static function () use (&$level): void {
            $level = 0;
        });
        $driver->method('isConnected')->willReturn(false);
        $database = $this->database($driver);
        try {
            (new Connection($database, 'audit', 1000))->transaction(static function () use (&$level, $changedLevel): string {
                $level = $changedLevel;
                return 'must not escape';
            });
            self::fail('Changed transaction boundary returned a result.');
        } catch (TransactionFailure $error) {
            self::assertInstanceOf(StoreException::class, $error->getPrevious());
            self::assertStringContainsString('transaction boundary changed', $error->getPrevious()->getMessage());
            self::assertNull($error->rollbackFailure);
            self::assertNull($error->disconnectFailure);
        }
        $this->expectException(StoreException::class);
        $this->expectExceptionMessage('Discard this physical write driver');
        (new Connection($database, 'audit', 1000))->transaction(
            static fn () => self::fail('Quarantined driver was reused.'),
        );
    }

    /** @return iterable<string,array{bool,bool,int}> */
    public static function invalidFinalBoundaries(): iterable
    {
        yield 'commit false with level zero' => [true, false, 0];
        yield 'commit true with remaining transaction' => [true, true, 1];
        yield 'rollback false with level zero' => [false, false, 0];
        yield 'rollback true with remaining transaction' => [false, true, 1];
    }

    #[DataProvider('invalidFinalBoundaries')]
    public function testFalseAcknowledgementOrWrongFinalLevelQuarantines(
        bool $commit, bool $acknowledgement, int $finalLevel,
    ): void {
        $level = 0;
        $driver = $this->createMock(DriverInterface::class);
        $driver->method('getType')->willReturn('Postgres');
        $driver->method('isReadonly')->willReturn(false);
        $driver->method('getTransactionLevel')->willReturnCallback(static function () use (&$level): int {
            return $level;
        });
        $driver->expects(self::once())->method('beginTransaction')->willReturnCallback(static function () use (&$level): bool {
            $level = 1;
            return true;
        });
        $driver->method('execute')->willReturn(0);
        $statement = $this->createMock(StatementInterface::class);
        $statement->expects(self::once())->method('fetch')->willReturn([
            'commit_mode' => 'on', 'xid' => '123', 'pid' => 42,
            'version' => 160000, 'fsync' => 'on', 'full_page_writes' => 'on',
        ]);
        $statement->expects(self::once())->method('close');
        $driver->expects(self::once())->method('query')->willReturn($statement);
        $boundary = $commit ? 'commitTransaction' : 'rollbackTransaction';
        $driver->expects(self::once())->method($boundary)
            ->willReturnCallback(static function () use (&$level, $finalLevel, $acknowledgement): bool {
                $level = $finalLevel;
                return $acknowledgement;
            });
        $driver->expects(self::never())->method($commit ? 'rollbackTransaction' : 'commitTransaction');
        $driver->expects(self::once())->method('disconnect')->willReturnCallback(static function () use (&$level): void {
            $level = 0;
        });
        $driver->method('isConnected')->willReturn(false);
        $database = $this->database($driver);
        $primary = new \RuntimeException('operation fault');
        try {
            (new Connection($database, 'audit', 1000))->transaction(static function () use ($commit, $primary): string {
                if (!$commit) {
                    throw $primary;
                }
                return 'must not escape';
            });
            self::fail('Unconfirmed transaction boundary was accepted.');
        } catch (TransactionFailure $error) {
            self::assertNull($error->disconnectFailure);
            if ($commit) {
                self::assertStringContainsString('confirm commit', $error->getPrevious()->getMessage());
                self::assertNull($error->rollbackFailure);
            } else {
                self::assertSame($primary, $error->getPrevious());
                self::assertInstanceOf(StoreException::class, $error->rollbackFailure);
                self::assertStringContainsString('confirm rollback', $error->rollbackFailure->getMessage());
            }
        }
        $this->expectException(StoreException::class);
        $this->expectExceptionMessage('Discard this physical write driver');
        (new Connection($database, 'audit', 1000))->transaction(
            static fn () => self::fail('Quarantined driver was reused.'),
        );
    }

    private function database(DriverInterface $driver): DatabaseInterface
    {
        $database = $this->createMock(DatabaseInterface::class);
        $database->expects(self::atLeastOnce())->method('getDriver')->with(DatabaseInterface::WRITE)->willReturn($driver);
        return $database;
    }
}
