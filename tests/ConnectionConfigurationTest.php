<?php
declare(strict_types=1);

namespace Componenta\Idempotency\Cycle\Tests;

use Componenta\Idempotency\Cycle\{ConcurrencyMode, DedicatedDatabaseFactory, PostgresStore};
use Componenta\Idempotency\Cycle\Internal\{Connection, CursorFailure, TransactionFailure};
use Cycle\Database\Config\Postgres\DsnConnectionConfig;
use Cycle\Database\Config\PostgresDriverConfig;
use Cycle\Database\Driver\Postgres\PostgresDriver;
use Componenta\Idempotency\{Request, StoreException};
use Cycle\Database\DatabaseInterface;
use Cycle\Database\Driver\DriverInterface;
use Cycle\Database\StatementInterface;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

final class ConnectionConfigurationTest extends TestCase
{
    public function testDedicatedFactoryCreatesIndependentLazyDriversWithSafeDefaults(): void
    {
        $dsn = 'pgsql:host=127.0.0.1;port=1;dbname=unused';
        $first = DedicatedDatabaseFactory::create($dsn, 'unused', 'unused');
        $second = DedicatedDatabaseFactory::create($dsn);
        $driver = $first->getDriver(DatabaseInterface::WRITE);
        self::assertInstanceOf(PostgresDriver::class, $driver);
        self::assertNotSame($driver, $second->getDriver(DatabaseInterface::WRITE));
        self::assertSame($driver, $first->getDriver(DatabaseInterface::READ));
        self::assertFalse($driver->isConnected());
        self::assertFalse($driver->isReadonly());
        self::assertSame(['pg_catalog'], $driver->getSearchSchemas());
        // Inspect Cycle's debug metadata in the test only; production never
        // depends on this structure to extract or modify driver settings.
        $config = $driver->__debugInfo()['options'];
        self::assertInstanceOf(PostgresDriverConfig::class, $config);
        self::assertFalse($config->reconnect);
        self::assertFalse($config->queryCache);
        self::assertFalse($config->options['logInterpolatedQueries']);
        self::assertFalse($config->options['logQueryParameters']);
        self::assertInstanceOf(DsnConnectionConfig::class, $config->connection);
        self::assertSame($dsn, $config->connection->getDsn());
        self::assertSame('unused', $config->connection->getUsername());
        self::assertSame('unused', $config->connection->getPassword());
        $options = $config->connection->getOptions();
        self::assertSame(\PDO::ERRMODE_EXCEPTION, $options[\PDO::ATTR_ERRMODE]);
        self::assertFalse($options[\PDO::ATTR_EMULATE_PREPARES]);
        self::assertFalse($options[\PDO::ATTR_PERSISTENT]);
        self::assertSame(5, $options[\PDO::ATTR_TIMEOUT]);
        self::assertTrue((new Connection($first, 'audit', 1000))->supportsNativePayload());
        $borrowed = $this->createStub(DriverInterface::class);
        $borrowed->method('getType')->willReturn('Postgres');
        $borrowed->method('isReadonly')->willReturn(false);
        self::assertFalse($this->connection($borrowed)->supportsNativePayload());
        self::assertSame(['schema' => 'audit', 'timeoutMilliseconds' => 1000],
            (new Connection($first, 'audit', 1000))->__debugInfo());
    }

    /** @return iterable<string,array{int,int,int}> */
    public static function validDedicatedTimeouts(): iterable
    {
        yield 'minimum' => [1, 2, 1];
        yield 'maximum' => [2147483647, 2147483647, 2147483647];
    }

    #[DataProvider('validDedicatedTimeouts')]
    public function testDedicatedFactoryAcceptsInclusiveTimeoutBoundaries(int $statement, int $connect, int $idle): void
    {
        $database = DedicatedDatabaseFactory::create('pgsql:host=127.0.0.1;dbname=unused',
            statementTimeoutMilliseconds: $statement, connectTimeoutSeconds: $connect,
            idleTransactionTimeoutMilliseconds: $idle);
        $driver = $database->getDriver(DatabaseInterface::WRITE);
        self::assertFalse($driver->isConnected());
        self::assertSame($connect, $driver->__debugInfo()['options']->connection->getOptions()[\PDO::ATTR_TIMEOUT]);
    }

    /** @return iterable<string,array{string}> */
    public static function invalidDsns(): iterable
    {
        yield 'empty' => [''];
        yield 'missing prefix' => ['host=localhost'];
        yield 'other driver' => ['sqlite::memory:'];
        yield 'empty PostgreSQL DSN' => ['pgsql:'];
    }

    #[DataProvider('invalidDsns')]
    public function testDedicatedFactoryRejectsInvalidDsnWithoutDisclosingIt(string $dsn): void
    {
        $this->expectException(\InvalidArgumentException::class);
        $this->expectExceptionMessage('A nonempty PostgreSQL PDO DSN is required.');
        DedicatedDatabaseFactory::create($dsn);
    }

    /** @return iterable<string,array{?string,?string}> */
    public static function emptyCredentials(): iterable
    {
        yield 'empty user' => ['', null];
        yield 'empty password' => [null, ''];
        yield 'both empty' => ['', ''];
    }

    #[DataProvider('emptyCredentials')]
    public function testDedicatedFactoryRejectsEmptyCredentials(?string $user, ?string $password): void
    {
        $this->expectException(\InvalidArgumentException::class);
        $this->expectExceptionMessage('Use null instead of empty database credentials.');
        DedicatedDatabaseFactory::create('pgsql:host=127.0.0.1;dbname=unused', $user, $password);
    }

    /** @return iterable<string,array{int,int,int}> */
    public static function invalidDedicatedTimeouts(): iterable
    {
        yield 'zero statement timeout' => [0, 5, 30000];
        yield 'overflow statement timeout' => [2147483648, 5, 30000];
        yield 'zero idle timeout' => [5000, 5, 0];
        yield 'overflow idle timeout' => [5000, 5, 2147483648];
        yield 'too short connection timeout' => [5000, 1, 30000];
        yield 'overflow connection timeout' => [5000, 2147483648, 30000];
    }

    #[DataProvider('invalidDedicatedTimeouts')]
    public function testDedicatedFactoryRejectsUnboundedOrInvalidTimeouts(int $statement, int $connect, int $idle): void
    {
        $this->expectException(\InvalidArgumentException::class);
        DedicatedDatabaseFactory::create('pgsql:host=127.0.0.1;dbname=unused',
            statementTimeoutMilliseconds: $statement, connectTimeoutSeconds: $connect,
            idleTransactionTimeoutMilliseconds: $idle);
    }

    /** @return iterable<string,array{int,bool}> */
    public static function timeoutBounds(): iterable
    {
        yield 'smallest valid timeout' => [1, true];
        yield 'largest valid timeout' => [2147483647, true];
        yield 'zero timeout' => [0, false];
        yield 'negative timeout' => [-1, false];
        yield 'overflow timeout' => [2147483648, false];
    }

    #[DataProvider('timeoutBounds')]
    public function testTimeoutBoundsAreValidatedBeforeDriverAccess(int $timeout, bool $valid): void
    {
        $database = $this->createMock(DatabaseInterface::class);
        $driver = $this->createStub(DriverInterface::class);
        $driver->method('getType')->willReturn('Postgres');
        $driver->method('isReadonly')->willReturn(false);
        $database->expects($valid ? self::once() : self::never())->method('getDriver')
            ->with(DatabaseInterface::WRITE)->willReturn($driver);
        if (!$valid) {
            $this->expectException(\InvalidArgumentException::class);
        }
        $connection = new Connection($database, 'audit', $timeout);
        self::assertSame($timeout, $connection->__debugInfo()['timeoutMilliseconds']);
    }

    /** @return iterable<string,array{string,bool}> */
    public static function unsuitableDrivers(): iterable
    {
        yield 'non-PostgreSQL write driver' => ['SQLite', false];
        yield 'read-only PostgreSQL driver' => ['Postgres', true];
        yield 'non-PostgreSQL read-only driver' => ['MySQL', true];
    }

    #[DataProvider('unsuitableDrivers')]
    public function testUnsuitableDriverCannotInitializeStore(string $type, bool $readOnly): void
    {
        $driver = $this->createMock(DriverInterface::class);
        $driver->method('getType')->willReturn($type);
        $driver->method('isReadonly')->willReturn($readOnly);
        $driver->expects(self::never())->method('beginTransaction');
        $this->expectException(StoreException::class);
        $this->expectExceptionMessage('Cannot initialize PostgreSQL idempotency connection');
        $this->connection($driver);
    }

    /** @return iterable<string,array{string,string}> */
    public static function databaseDiagnostics(): iterable
    {
        yield 'Cycle without PDO' => ['cycle', 'PostgreSQL driver failure.'];
        yield 'PDO errorInfo preferred over numeric code' => ['pdo', 'PostgreSQL driver failure (SQLSTATE 23514).'];
        yield 'invalid SQLSTATE is not disclosed' => ['invalid', 'PostgreSQL driver failure.'];
        yield 'nested database error' => ['nested', 'PostgreSQL driver failure (SQLSTATE 23514).'];
    }

    #[DataProvider('databaseDiagnostics')]
    public function testInitializationDatabaseDiagnosticsAreSanitized(string $kind, string $expected): void
    {
        $secret = 'secret database value';
        $pdo = new \PDOException($secret, 7);
        $pdo->errorInfo = [$kind === 'invalid' ? $secret : '23514', 7, $secret];
        $failure = match ($kind) {
            'cycle' => new \Cycle\Database\Exception\StatementException(new \RuntimeException($secret), 'SQL ' . $secret),
            'nested' => new \RuntimeException($secret, 0, new \Cycle\Database\Exception\StatementException($pdo, 'SQL ' . $secret)),
            default => $pdo,
        };
        $database = $this->createMock(DatabaseInterface::class);
        $database->expects(self::once())->method('getDriver')
            ->with(DatabaseInterface::WRITE)->willThrowException($failure);
        try {
            new Connection($database, 'audit', 1000);
            self::fail('Initialization failure did not propagate.');
        } catch (StoreException $error) {
            self::assertSame('Cannot initialize PostgreSQL idempotency connection.', $error->getMessage());
            $safe = $error->getPrevious();
            self::assertInstanceOf(StoreException::class, $safe);
            self::assertSame($expected, $safe->getMessage());
            self::assertNull($safe->getPrevious());
            self::assertStringNotContainsString($secret, (string) $error);
        }
    }

    public function testAllClosesCursorOnSuccessAndFetchFailure(): void
    {
        $driver = $this->createMock(DriverInterface::class);
        $driver->method('getType')->willReturn('Postgres');
        $driver->method('isReadonly')->willReturn(false);
        $first = $this->createMock(StatementInterface::class);
        $first->expects(self::once())->method('fetchAll')->willReturn([['value' => 'a'], ['value' => 'b']]);
        $first->expects(self::once())->method('close');
        $second = $this->createMock(StatementInterface::class);
        $fault = new \RuntimeException('fetch failed');
        $second->expects(self::once())->method('fetchAll')->willThrowException($fault);
        $second->expects(self::once())->method('close');
        $driver->expects(self::exactly(2))->method('query')->willReturnOnConsecutiveCalls($first, $second);
        $connection = $this->connection($driver);
        self::assertSame([['value' => 'a'], ['value' => 'b']], $connection->all('SELECT value'));
        try {
            $connection->all('SELECT value');
            self::fail('Fetch failure was ignored.');
        } catch (\RuntimeException $error) {
            self::assertSame($fault, $error);
        }
    }

    #[DataProvider('unusablePostgresRows')]
    public function testInvalidDriverRowIsRejectedAndTheCursorIsClosed(mixed $row, string $message): void
    {
        $statement = $this->createMock(StatementInterface::class);
        $statement->expects(self::once())->method('fetch')->willReturn($row);
        $statement->expects(self::once())->method('close');
        $driver = $this->createStub(DriverInterface::class);
        $driver->method('getType')->willReturn('Postgres');
        $driver->method('isReadonly')->willReturn(false);
        $driver->method('query')->willReturn($statement);

        $this->expectException(StoreException::class);
        $this->expectExceptionMessage($message);
        $this->connection($driver)->one('SELECT value');
    }

    /** @return iterable<string,array{mixed,string}> */
    public static function unusablePostgresRows(): iterable
    {
        yield 'object fetch mode' => [(object) ['value' => 'example'], 'Expected an associative PostgreSQL row.'];
        yield 'positional fetch mode' => [['example'], 'Invalid PostgreSQL column name.'];
    }

    public function testStoreCannotBeSerialized(): void
    {
        $store = new PostgresStore(DedicatedDatabaseFactory::create('pgsql:host=127.0.0.1;port=1;dbname=unused'));

        $this->expectException(\LogicException::class);
        $this->expectExceptionMessage('Database stores must not be serialized.');
        serialize($store);
    }

    public function testStoreCannotBeRestoredFromSerializedState(): void
    {
        $class = PostgresStore::class;
        $value = sprintf('O:%d:"%s":0:{}', strlen($class), $class);

        $this->expectException(\LogicException::class);
        $this->expectExceptionMessage('Database stores must not be unserialized.');
        unserialize($value, ['allowed_classes' => [$class]]);
    }

    public function testStoreRejectsPayloadCapacityAboveTheMaximumBeforeUsingTheDatabase(): void
    {
        $database = $this->createMock(DatabaseInterface::class);
        $database->expects(self::never())->method('getDriver');

        $this->expectException(\InvalidArgumentException::class);
        $this->expectExceptionMessage('Payload limit must be between 0 and 64 MiB.');
        new PostgresStore($database, maxPayloadBytes: 64 * 1024 * 1024 + 1);
    }

    /** @return iterable<string,array{bool,bool}> */
    public static function simultaneousCursorFailures(): iterable
    {
        yield 'single row database errors' => [false, true];
        yield 'multiple rows database errors' => [true, true];
        yield 'single row custom errors' => [false, false];
        yield 'multiple rows custom errors' => [true, false];
    }

    #[DataProvider('simultaneousCursorFailures')]
    public function testReadAndCloseFailuresPreserveBothCauses(bool $all, bool $databaseErrors): void
    {
        $read = new \RuntimeException('custom read failure');
        $close = new \RuntimeException('custom close failure');
        if ($databaseErrors) {
            $read = new \PDOException('private read data');
            $read->errorInfo = ['22000', 0, 'private read data'];
            $close = new \PDOException('private close data');
            $close->errorInfo = ['08006', 0, 'private close data'];
        }
        $statement = $this->createMock(StatementInterface::class);
        $statement->expects(self::once())->method($all ? 'fetchAll' : 'fetch')->willThrowException($read);
        $statement->expects(self::once())->method('close')->willThrowException($close);
        $driver = $this->createMock(DriverInterface::class);
        $driver->method('getType')->willReturn('Postgres');
        $driver->method('isReadonly')->willReturn(false);
        $driver->expects(self::once())->method('query')->willReturn($statement);
        $connection = $this->connection($driver);
        try {
            $all ? $connection->all('SELECT value') : $connection->one('SELECT value');
            self::fail('Simultaneous cursor failures were ignored.');
        } catch (CursorFailure $error) {
            if ($databaseErrors) {
                self::assertInstanceOf(StoreException::class, $error->getPrevious());
                self::assertSame('PostgreSQL driver failure (SQLSTATE 22000).', $error->getPrevious()->getMessage());
                self::assertNull($error->getPrevious()->getPrevious());
                self::assertInstanceOf(StoreException::class, $error->closeFailure);
                self::assertSame('PostgreSQL driver failure (SQLSTATE 08006).', $error->closeFailure->getMessage());
                self::assertNull($error->closeFailure->getPrevious());
                self::assertStringNotContainsString('private read data', (string) $error);
                self::assertStringNotContainsString('private close data', (string) $error->closeFailure);
            } else {
                self::assertSame($read, $error->getPrevious());
                self::assertSame($close, $error->closeFailure);
            }
        }
    }

    /** @return array<string,int|string> */
    private static function healthyContext(): array
    {
        return [
            'commit_mode' => 'on',
            'xid' => '123',
            'pid' => 42,
            'version' => 160000,
            'fsync' => 'on',
            'full_page_writes' => 'on',
        ];
    }

    /** @return iterable<string,array{array<string,mixed>|false,string}> */
    public static function unsafeContexts(): iterable
    {
        $healthy = self::healthyContext();
        foreach ([
            'unsupported version' => [['version' => 150099], '16 or newer'],
            'invalid version' => [['version' => 'invalid'], 'Invalid integer'],
            'fsync disabled' => [['fsync' => 'off'], 'fsync=on'],
            'full page writes disabled' => [['full_page_writes' => 'off'], 'full_page_writes=on'],
            'missing full page writes' => [['full_page_writes' => null], 'full_page_writes=on'],
            'asynchronous commit' => [['commit_mode' => 'off'], 'durable synchronous commit mode'],
            'remote write without flush guarantee' => [['commit_mode' => 'remote_write'], 'durable synchronous commit mode'],
            'invalid backend PID' => [['pid' => 'invalid'], 'Invalid integer'],
            'missing transaction ID' => [['xid' => null], 'Invalid string'],
        ] as $name => [$override, $message]) {
            yield $name => [array_replace($healthy, $override), $message];
        }
        yield 'missing context' => [false, 'Invalid string'];
    }

    /** @param array<string,mixed>|false $context */
    #[DataProvider('unsafeContexts')]
    public function testUnsafeContextIsRejectedBeforeOperationAndConfirmedRollbackPermitsReuse(
        array|false $context,
        string $message,
    ): void {
        $level = 0;
        $operations = 0;
        $rollbacks = 0;
        $driver = $this->createMock(DriverInterface::class);
        $driver->method('getType')->willReturn('Postgres');
        $driver->method('isReadonly')->willReturn(false);
        $driver->method('getTransactionLevel')->willReturnCallback(static function () use (&$level): int {
            return $level;
        });
        $driver->expects(self::exactly(2))->method('beginTransaction')
            ->willReturnCallback(static function () use (&$level): bool {
                self::assertSame(0, $level);
                $level = 1;
                return true;
            });
        $driver->method('execute')->willReturn(0);
        $driver->expects(self::once())->method('rollbackTransaction')
            ->willReturnCallback(static function () use (&$level, &$rollbacks, &$operations): bool {
                self::assertSame(1, $level);
                self::assertSame(0, $operations);
                ++$rollbacks;
                $level = 0;
                return true;
            });
        $driver->expects(self::once())->method('commitTransaction')
            ->willReturnCallback(static function () use (&$level, &$operations, &$rollbacks): bool {
                self::assertSame(1, $level);
                self::assertSame(1, $operations);
                self::assertSame(1, $rollbacks);
                $level = 0;
                return true;
            });
        $driver->expects(self::never())->method('disconnect');
        $driver->expects(self::exactly(3))->method('query')->willReturnOnConsecutiveCalls(
            $this->statement($context),
            $this->statement(self::healthyContext()),
            $this->statement(['status' => 'committed', 'pid' => 42]),
        );
        $connection = $this->connection($driver);
        $operation = static function () use (&$operations): string {
            ++$operations;
            return 'result';
        };

        try {
            $connection->transaction($operation);
            self::fail('An unsafe database configuration was accepted.');
        } catch (StoreException $error) {
            self::assertNotInstanceOf(TransactionFailure::class, $error);
            self::assertStringContainsString($message, $error->getMessage());
        }

        self::assertSame(0, $operations);
        self::assertSame(0, $level);
        self::assertSame(1, $rollbacks);
        self::assertSame('result', $connection->transaction($operation));
        self::assertSame(1, $operations);
        self::assertSame(0, $level);
    }

    /** @return iterable<string,array{string,array<string,mixed>,string}> */
    public static function malformedLockAndClockProjections(): iterable
    {
        foreach ([null, 0, 2, '0', 'invalid'] as $i => $count) {
            yield 'invalid key lock ' . $i => ['key', ['key_locked' => $count],
                $count === null || $count === 'invalid' ? 'Invalid integer' : 'Cannot establish the idempotency key lock'];
        }
        yield 'shared time regressed' => ['shared', ['observed' => 101, 'instant' => 100], 'Invalid idempotency clock observation'];
        yield 'exclusive time regressed' => ['exclusive', ['observed' => 101, 'instant' => 100, 'updated' => 0], 'Cannot persist the idempotency clock'];
        yield 'advance without update' => ['exclusive', ['observed' => 100, 'instant' => 101, 'updated' => 0], 'Cannot persist the idempotency clock'];
        yield 'multiple updates' => ['exclusive', ['observed' => 100, 'instant' => 101, 'updated' => 2], 'Cannot persist the idempotency clock'];
        yield 'spurious update' => ['exclusive', ['observed' => 100, 'instant' => 100, 'updated' => 1], 'Cannot persist the idempotency clock'];
        yield 'missing update count' => ['exclusive', ['observed' => 100, 'instant' => 101], 'Invalid integer'];
    }

    /** @param array<string,mixed> $projection */
    #[DataProvider('malformedLockAndClockProjections')]
    public function testMalformedLockAndClockProjectionsFailBeforeRecordAccess(string $phase, array $projection, string $message): void
    {
        $level = 0;
        $calls = 0;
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
        $driver->expects(self::once())->method('rollbackTransaction')->willReturnCallback(static function () use (&$level): bool {
            self::assertSame(1, $level);
            $level = 0;
            return true;
        });
        $driver->expects(self::never())->method('commitTransaction');
        $driver->expects(self::never())->method('disconnect');
        $driver->method('execute')->willReturn(0);
        $rows = [self::healthyContext() + ($phase === 'key' ? $projection : ['key_locked' => 1])];
        if ($phase !== 'key') {
            $rows[] = ['total' => 2];
            $rows[] = $projection;
        }
        $statements = array_map(fn (array $row): StatementInterface => $this->statement($row), $rows);
        $driver->expects(self::exactly(count($statements)))->method('query')->willReturnOnConsecutiveCalls(...$statements);
        $connection = $this->connection($driver, $phase === 'exclusive' ? ConcurrencyMode::ExclusiveClock : ConcurrencyMode::PerKey);
        try {
            $connection->keyTransaction(Request::fromPayload('scope', 'key', 'input'), static function (int $now) use (&$calls): void {
                ++$calls;
            });
            self::fail('Invalid locking/clock result was accepted.');
        } catch (StoreException $error) {
            self::assertNotInstanceOf(TransactionFailure::class, $error);
            self::assertStringContainsString($message, $error->getMessage());
        }
        self::assertSame(0, $calls);
        self::assertSame(0, $level);
    }

    /** @return iterable<string,array{string}> */
    public static function durableModes(): iterable
    {
        yield 'synchronous commit' => ['on'];
        yield 'remote apply' => ['remote_apply'];
    }

    #[DataProvider('durableModes')]
    public function testDurableCommitModeAndStringDatabaseIntegersAreAccepted(string $mode): void
    {
        $level = 0;
        $driver = $this->createMock(DriverInterface::class);
        $driver->method('getType')->willReturn('Postgres');
        $driver->method('isReadonly')->willReturn(false);
        $driver->method('getTransactionLevel')->willReturnCallback(static function () use (&$level): int {
            return $level;
        });
        $driver->expects(self::once())->method('beginTransaction')
            ->willReturnCallback(static function () use (&$level): bool {
                $level = 1;
                return true;
            });
        $driver->method('execute')->willReturn(0);
        $driver->expects(self::once())->method('commitTransaction')
            ->willReturnCallback(static function () use (&$level): bool {
                $level = 0;
                return true;
            });
        $driver->expects(self::never())->method('rollbackTransaction');
        $driver->expects(self::never())->method('disconnect');
        $driver->expects(self::exactly(2))->method('query')->willReturnOnConsecutiveCalls(
            $this->statement(array_replace(self::healthyContext(), [
                'commit_mode' => $mode, 'pid' => '42', 'version' => '160000',
            ])),
            $this->statement(['status' => 'committed', 'pid' => '42']),
        );
        self::assertSame(42, $this->connection($driver)->transaction(static fn (): int => 42));
        self::assertSame(0, $level);
    }

    /** @param array<string,mixed>|false $row */
    private function statement(array|false $row): StatementInterface
    {
        $statement = $this->createMock(StatementInterface::class);
        $statement->expects(self::once())->method('fetch')->willReturn($row);
        $statement->expects(self::once())->method('close');
        return $statement;
    }

    private function connection(DriverInterface $driver, ConcurrencyMode $mode = ConcurrencyMode::PerKey): Connection
    {
        $database = $this->createMock(DatabaseInterface::class);
        $database->expects(self::atLeastOnce())->method('getDriver')->with(DatabaseInterface::WRITE)->willReturn($driver);
        return new Connection($database, 'audit', 1000, $mode);
    }
}
