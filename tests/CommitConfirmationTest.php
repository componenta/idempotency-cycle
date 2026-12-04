<?php
declare(strict_types=1);

namespace Componenta\Idempotency\Cycle\Tests;

use Componenta\Idempotency\Cycle\Internal\{Connection, CursorFailure, TransactionFailure};
use Componenta\Idempotency\StoreException;
use Cycle\Database\DatabaseInterface;
use Cycle\Database\Driver\DriverInterface;
use Cycle\Database\StatementInterface;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

final class CommitConfirmationTest extends TestCase
{
    /** @return iterable<string,array{array<string,mixed>|false,string,bool}> */
    public static function confirmationOutcomes(): iterable
    {
        yield 'committed with integer PID' => [['status' => 'committed', 'pid' => 42], '', true];
        yield 'committed with string PID' => [['status' => 'committed', 'pid' => '42'], '', true];
        yield 'aborted transaction' => [['status' => 'aborted', 'pid' => 42], '', false];
        yield 'transaction still in progress' => [['status' => 'in progress', 'pid' => 42], '', false];
        yield 'transaction status no longer available' => [['status' => null, 'pid' => 42], '', false];
        yield 'different backend' => [['status' => 'committed', 'pid' => 43], '', false];
        yield 'malformed PID' => [['status' => 'committed', 'pid' => 'not an integer'], '', false];
        yield 'missing row' => [false, '', false];
        yield 'query failure' => [false, 'query', false];
        yield 'fetch failure' => [false, 'fetch', false];
        yield 'cursor close failure' => [['status' => 'committed', 'pid' => 42], 'close', false];
        yield 'simultaneous fetch and close failures' => [false, 'both', false];
    }

    /** @param array<string,mixed>|false $row */
    #[DataProvider('confirmationOutcomes')]
    public function testOnlyConfirmedCommitOnOriginalBackendReleasesResult(array|false $row, string $failureAt, bool $confirmed): void
    {
        $level = 0;
        $committed = false;
        $operations = 0;
        $fault = new \RuntimeException('Injected confirmation failure: ' . $failureAt);
        $closeFault = new \RuntimeException('Injected independent close failure.');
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
        $driver->expects(self::once())->method('commitTransaction')->willReturnCallback(static function () use (&$level, &$committed, &$operations): bool {
            self::assertSame(1, $level);
            self::assertSame(1, $operations);
            $level = 0;
            $committed = true;
            return true;
        });
        $driver->expects(self::never())->method('rollbackTransaction');
        $driver->expects($confirmed ? self::never() : self::once())->method('disconnect');
        $driver->expects($confirmed ? self::never() : self::once())->method('isConnected')->willReturn(false);

        $context = $this->createMock(StatementInterface::class);
        $context->expects(self::once())->method('fetch')->willReturn([
            'commit_mode' => 'on', 'xid' => '123', 'pid' => 42,
            'version' => 160000, 'fsync' => 'on', 'full_page_writes' => 'on',
        ]);
        $context->expects(self::once())->method('close');
        $confirmation = null;
        if ($failureAt !== 'query') {
            $confirmation = $this->createMock(StatementInterface::class);
            $fetch = $confirmation->expects(self::once())->method('fetch');
            if ($failureAt === 'fetch' || $failureAt === 'both') {
                $fetch->willThrowException($fault);
            } else {
                $fetch->willReturn($row);
            }
            $close = $confirmation->expects(self::once())->method('close');
            if ($failureAt === 'close' || $failureAt === 'both') {
                $close->willThrowException($failureAt === 'both' ? $closeFault : $fault);
            }
        }
        $queries = 0;
        $driver->expects(self::exactly(2))->method('query')->willReturnCallback(
            static function (string $sql, array $parameters = []) use (&$queries, &$committed, &$level, $context, $confirmation, $fault): StatementInterface {
                if (++$queries === 1) {
                    self::assertStringContainsString('pg_current_xact_id()', $sql);
                    self::assertSame(1, $level);
                    self::assertFalse($committed);
                    return $context;
                }
                self::assertStringContainsString('pg_xact_status', $sql);
                self::assertSame(['xid' => '123'], $parameters);
                self::assertTrue($committed);
                self::assertSame(0, $level);
                return $confirmation ?? throw $fault;
            },
        );
        $database = $this->createMock(DatabaseInterface::class);
        $database->expects(self::atLeastOnce())->method('getDriver')->with(DatabaseInterface::WRITE)->willReturn($driver);
        $connection = new Connection($database, 'audit', 1000);
        $operation = static function () use (&$operations): string {
            ++$operations;
            return 'operation result';
        };

        if ($confirmed) {
            self::assertSame('operation result', $connection->transaction($operation));
            self::assertSame(1, $operations);
            return;
        }
        try {
            $connection->transaction($operation);
            self::fail('An unconfirmed transaction returned a result.');
        } catch (TransactionFailure $error) {
            self::assertSame(1, $operations);
            self::assertNull($error->rollbackFailure);
            self::assertNull($error->disconnectFailure);
            if ($failureAt === '') {
                self::assertInstanceOf(StoreException::class, $error->getPrevious());
            } elseif ($failureAt === 'both') {
                $cursor = $error->getPrevious();
                self::assertInstanceOf(CursorFailure::class, $cursor);
                self::assertSame($fault, $cursor->getPrevious());
                self::assertSame($closeFault, $cursor->closeFailure);
            } else {
                self::assertSame($fault, $error->getPrevious());
            }
        }
        $this->expectException(StoreException::class);
        $this->expectExceptionMessage('Discard this physical write driver');
        (new Connection($database, 'audit', 1000))->transaction($operation);
    }
}
