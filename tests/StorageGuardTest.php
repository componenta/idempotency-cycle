<?php
declare(strict_types=1);

namespace Componenta\Idempotency\Cycle\Tests;

use Componenta\Idempotency\{Attempt, Claim, Completed, Conflict, Executor, InProgress, Policy, Request, StoreException};
use Componenta\Idempotency\Cycle\{ConcurrencyMode, PostgresStore, Schema};
use Componenta\Idempotency\Cycle\Internal\{Connection, TransactionFailure};
use Cycle\Database\Database;
use Cycle\Database\DatabaseInterface;
use Cycle\Database\Driver\DriverInterface;
use Cycle\Database\StatementInterface;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

final class StorageGuardTest extends TestCase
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

    public function testPhysicalWriteDriverIsUsedEvenWhenReadDriverHasAnOpenTransaction(): void
    {
        $write = $this->fixture->connection()->getDriver(DatabaseInterface::WRITE);
        $read = $this->fixture->connection()->getDriver(DatabaseInterface::WRITE);
        $database = new Database('split-drivers', 'ignored_prefix_', $write, $read);
        self::assertTrue($read->beginTransaction());
        try {
            // A read-routed operation would be unable to use this driver:
            // it is inside a caller-owned transaction.
            $store = new PostgresStore($database, $this->fixture->schema);
            $request = Request::fromPayload('scope', 'write-driver', 'body');
            $claim = $store->acquire($request, new Policy(60, 120));
            self::assertInstanceOf(Claim::class, $claim);
            self::assertTrue($store->complete($claim, 'result'));
            $result = $store->inspect($request);
            self::assertInstanceOf(Completed::class, $result);
            self::assertSame('result', $result->payload);
            self::assertSame(1, $read->getTransactionLevel());
            self::assertSame(0, $write->getTransactionLevel());
        } finally {
            $read->rollbackTransaction();
        }
    }

    public function testSameDriverReentrantOperationIsRejectedAndOuterTransactionCanCommit(): void
    {
        $database = $this->fixture->connection();
        $outer = new Connection($database, $this->fixture->schema, 5000);
        $inner = new Connection($database, $this->fixture->schema, 5000);
        $independent = new Connection($this->fixture->connection(), $this->fixture->schema, 5000);
        $result = $outer->transaction(static function () use ($inner, $independent): string {
            try {
                $inner->transaction(static fn () => self::fail('Reentrant transaction was invoked.'));
                self::fail('Reentrant access was accepted.');
            } catch (StoreException $e) {
                self::assertStringContainsString('concurrent or reentrant operation', $e->getMessage());
            }
            self::assertSame('independent', $independent->transaction(static fn (): string => 'independent'));
            return 'outer';
        });
        self::assertSame('outer', $result);
        self::assertSame('reused', $inner->transaction(static fn (): string => 'reused'));
    }

    public function testIndependentKeysProceedConcurrentlyButSameKeyAndMaintenanceAreFenced(): void
    {
        $this->fixture->advance(86400);
        $held = Request::fromPayload("shared\0", 'held', 'body');
        $other = Request::fromPayload("shared\0", 'other', 'body');
        $policy = new Policy(60, 120);
        $outer = new Connection($this->fixture->connection(), $this->fixture->schema, 5000);
        $parallel = new PostgresStore($this->fixture->connection(), $this->fixture->schema, 100);
        $outer->keyTransaction($held, static function (int $now) use ($parallel, $held, $other, $policy): void {
            $claim = $parallel->acquire($other, $policy);
            self::assertInstanceOf(Claim::class, $claim);
            $state = $parallel->inspect($other);
            self::assertInstanceOf(InProgress::class, $state);
            self::assertSame($now + 60, $state->leaseUntil);
            foreach ([
                static fn () => $parallel->acquire($held, $policy),
                static fn () => $parallel->inspect($held),
                static fn () => $parallel->findUnknown(),
                static fn () => $parallel->pruneExpired(),
            ] as $blocked) {
                try {
                    $blocked();
                    self::fail('A conflicting key or exclusive maintenance lock was granted.');
                } catch (StoreException $error) {
                    self::assertMatchesRegularExpression('/SQLSTATE (55P03|57014)/', $error->getMessage());
                }
            }
            self::assertTrue($parallel->complete($claim, 'independent'));
        });
        self::assertNull($parallel->inspect($held));
        self::assertInstanceOf(Claim::class, $parallel->acquire($held, $policy));
        self::assertSame('independent', $parallel->inspect($other)->payload);
    }

    public function testExclusiveClockProfileDoesNotDependOnAdvisoryLockNamespace(): void
    {
        $this->fixture->advance(86400);
        $request = Request::fromPayload('untrusted-database', 'shared-key', 'input');
        $policy = new Policy(60, 120);
        $holder = $this->fixture->connection()->getDriver(DatabaseInterface::WRITE);
        self::assertTrue($holder->beginTransaction());
        try {
            $identity = 'componenta/idempotency:' . $this->fixture->schema . ':'
                . bin2hex($request->scope) . ':' . bin2hex($request->key);
            $holder->execute("SELECT pg_catalog.pg_advisory_xact_lock(
                pg_catalog.hashtextextended(CAST(:identity AS text) COLLATE \"C\", 0))", ['identity' => $identity]);

            $parallel = new PostgresStore($this->fixture->connection(), $this->fixture->schema, 100);
            try {
                $parallel->acquire($request, $policy);
                self::fail('Per-key mode bypassed an existing advisory lock.');
            } catch (StoreException $error) {
                self::assertMatchesRegularExpression('/SQLSTATE (55P03|57014)/', $error->getMessage());
            }

            // The explicit exclusive profile is immune to an unrelated role
            // holding this advisory lock. It still uses the real durable clock.
            $exclusive = new PostgresStore($this->fixture->connection(), $this->fixture->schema, 1000,
                concurrencyMode: ConcurrencyMode::ExclusiveClock);
            $claim = $exclusive->acquire($request, $policy);
            self::assertInstanceOf(Claim::class, $claim);
            self::assertTrue($exclusive->markUnknown($claim));
            self::assertEquals([$claim->attempt], $exclusive->findUnknown());
            self::assertTrue($exclusive->resolveCompleted($claim->attempt, "\0saved\xff"));
        } finally {
            self::assertTrue($holder->rollbackTransaction());
        }
        self::assertSame("\0saved\xff", $parallel->acquire($request, $policy)->payload);

        // Both profiles remain compatible: the exclusive clock cannot enter
        // while a per-key operation holds a shared clock lock.
        $outer = new Connection($this->fixture->connection(), $this->fixture->schema, 5000);
        $exclusive = new PostgresStore($this->fixture->connection(), $this->fixture->schema, 100,
            concurrencyMode: ConcurrencyMode::ExclusiveClock);
        $outer->keyTransaction($request, static function () use ($exclusive, $request): void {
            try {
                $exclusive->inspect($request);
                self::fail('Exclusive profile bypassed the shared clock lock.');
            } catch (StoreException $error) {
                self::assertMatchesRegularExpression('/SQLSTATE (55P03|57014)/', $error->getMessage());
            }
        });
        self::assertSame("\0saved\xff", $exclusive->inspect($request)->payload);
    }

    public function testClockAdvanceWhenSharedPredicateMissesUsesOneTransaction(): void
    {
        $clock = $this->fixture->table('idempotency_clock');
        self::assertSame(1, $this->fixture->driver()->execute("UPDATE $clock SET observed = 1"));
        $real = $this->fixture->connection()->getDriver(DatabaseInterface::WRITE);
        $driver = $this->createMock(DriverInterface::class);
        $driver->method('getType')->willReturn('Postgres');
        $driver->method('isReadonly')->willReturn(false);
        $driver->method('getTransactionLevel')->willReturnCallback($real->getTransactionLevel(...));
        $driver->expects(self::once())->method('beginTransaction')->willReturnCallback($real->beginTransaction(...));
        $driver->expects(self::never())->method('rollbackTransaction');
        $driver->expects(self::once())->method('commitTransaction')->willReturnCallback($real->commitTransaction(...));
        $driver->method('execute')->willReturnCallback($real->execute(...));
        $driver->method('query')->willReturnCallback($real->query(...));
        $database = $this->createMock(DatabaseInterface::class);
        $database->expects(self::atLeastOnce())->method('getDriver')->with(DatabaseInterface::WRITE)->willReturn($driver);
        $request = Request::fromPayload('clock', 'single-advance', 'body');
        $store = new PostgresStore($database, $this->fixture->schema);
        $claim = $store->acquire($request, new Policy(60, 120));
        self::assertInstanceOf(Claim::class, $claim);
        self::assertInstanceOf(InProgress::class, $this->fixture->store()->inspect($request));
        $statement = $this->fixture->driver()->query("SELECT observed FROM $clock");
        try {
            self::assertGreaterThan(1, (int) $statement->fetchColumn());
        } finally {
            $statement->close();
        }
    }

    public function testSharedClockAdvanceRetriesOnceAndOnlyAfterARealRollback(): void
    {
        $this->fixture->advance(86400);
        $real = $this->fixture->connection()->getDriver(DatabaseInterface::WRITE);
        $driver = $this->createMock(DriverInterface::class);
        $driver->method('getType')->willReturn('Postgres');
        $driver->method('isReadonly')->willReturn(false);
        $driver->method('getTransactionLevel')->willReturnCallback($real->getTransactionLevel(...));
        $driver->expects(self::exactly(2))->method('beginTransaction')->willReturnCallback($real->beginTransaction(...));
        $rolledBack = false;
        $driver->expects(self::once())->method('rollbackTransaction')->willReturnCallback(static function () use ($real, &$rolledBack): bool {
            self::assertSame(1, $real->getTransactionLevel());
            $rolledBack = $real->rollbackTransaction();
            self::assertTrue($rolledBack);
            self::assertSame(0, $real->getTransactionLevel());
            return $rolledBack;
        });
        $driver->expects(self::once())->method('commitTransaction')->willReturnCallback(static function () use ($real, &$rolledBack): bool {
            self::assertTrue($rolledBack);
            return $real->commitTransaction();
        });
        $driver->expects(self::never())->method('disconnect');
        $driver->method('execute')->willReturnCallback($real->execute(...));
        $injections = 0;
        $exclusiveSamples = 0;
        $driver->method('query')->willReturnCallback(function (string $sql, array $parameters = []) use ($real, &$injections, &$exclusiveSamples, &$rolledBack): StatementInterface {
            $statement = $real->query($sql, $parameters);
            if (str_contains($sql, 'SELECT observed FROM ONLY') && str_contains($sql, 'FOR UPDATE')) {
                self::assertTrue($rolledBack);
                ++$exclusiveSamples;
            }
            if (!str_contains($sql, 'FOR SHARE OF clock')) {
                return $statement;
            }
            ++$injections;
            self::assertFalse($rolledBack);
            try {
                $row = $statement->fetch();
                self::assertIsArray($row);
                // The time sample crossed a second after obtaining the shared
                // lock. Exercise the real rollback, not a mock of its result.
                $row['instant'] = (int) $row['observed'] + 1;
            } finally {
                $statement->close();
            }
            unset($statement);
            $projection = $this->createStub(StatementInterface::class);
            $projection->method('fetch')->willReturn($row);
            return $projection;
        });
        $database = $this->createMock(DatabaseInterface::class);
        $database->expects(self::atLeastOnce())->method('getDriver')->with(DatabaseInterface::WRITE)->willReturn($driver);
        $store = new PostgresStore($database, $this->fixture->schema);
        $request = Request::fromPayload('clock', 'confirmed-fallback', 'body');
        $claim = $store->acquire($request, new Policy(60, 120));
        self::assertInstanceOf(Claim::class, $claim);
        self::assertSame(1, $injections);
        self::assertSame(1, $exclusiveSamples);
        $fresh = $this->fixture->store();
        self::assertInstanceOf(InProgress::class, $fresh->inspect($request));
        self::assertTrue($fresh->complete($claim, 'verified'));
        self::assertSame('verified', $fresh->inspect($request)->payload);
    }

    public function testSharedClockAdvanceRetriesOnlyAfterConfirmedRollback(): void
    {
        // Simulate the rare second-boundary crossing after a shared row lock.
        // The real clock is pinned so the shared query definitely locks a row.
        $this->fixture->advance(86400);
        $real = $this->fixture->connection()->getDriver(DatabaseInterface::WRITE);
        $driver = $this->createMock(DriverInterface::class);
        $driver->method('getType')->willReturn('Postgres');
        $driver->method('isReadonly')->willReturn(false);
        $driver->method('getTransactionLevel')->willReturnCallback($real->getTransactionLevel(...));
        $driver->expects(self::once())->method('beginTransaction')->willReturnCallback($real->beginTransaction(...));
        $driver->expects(self::once())->method('rollbackTransaction')->willReturn(false);
        $driver->expects(self::never())->method('commitTransaction');
        $driver->expects(self::once())->method('disconnect')->willReturnCallback($real->disconnect(...));
        $driver->method('isConnected')->willReturnCallback($real->isConnected(...));
        $driver->method('execute')->willReturnCallback($real->execute(...));
        $driver->method('query')->willReturnCallback(function (string $sql, array $parameters = []) use ($real): StatementInterface {
            $statement = $real->query($sql, $parameters);
            if (!str_contains($sql, 'FOR SHARE OF clock')) {
                return $statement;
            }
            try {
                $row = $statement->fetch();
                self::assertIsArray($row);
                $row['instant'] = (int) $row['observed'] + 1;
            } finally {
                $statement->close();
            }
            // Never retain the real PDOStatement in a PHPUnit callback. It
            // owns a reference to its PDO connection even after closeCursor().
            // Keeping it alive would defeat disconnect() in the rollback fault
            // below and retain the transaction and its locks until test teardown.
            unset($statement);
            $projection = $this->createStub(StatementInterface::class);
            $projection->method('fetch')->willReturn($row);
            return $projection;
        });
        $database = $this->createMock(DatabaseInterface::class);
        $database->expects(self::atLeastOnce())->method('getDriver')->with(DatabaseInterface::WRITE)->willReturn($driver);
        $store = new PostgresStore($database, $this->fixture->schema);
        $request = Request::fromPayload('clock', 'failed-upgrade', 'body');
        $calls = 0;
        try {
            (new Executor($store, new Policy(60, 120)))->execute($request, static function () use (&$calls): string {
                ++$calls;
                return 'must not run';
            });
            self::fail('An unconfirmed rollback was retried.');
        } catch (TransactionFailure $error) {
            self::assertStringContainsString('Rollback unconfirmed', $error->getMessage());
        }
        self::assertSame(0, $calls);
        self::assertFalse($real->isConnected());
        self::assertNull($this->fixture->store()->inspect($request));
    }

    public function testDiscoveryIndexMigrationWaitsForOperationsAndRequiresBothRelationLocks(): void
    {
        $this->fixture->advance(86400);
        $schema = $this->fixture->schema;
        $clock = $this->fixture->table('idempotency_clock');
        $records = $this->fixture->table();
        $admin = $this->fixture->driver();
        $admin->execute('DROP INDEX "' . $schema . '"."idempotency_unknown_identity"');
        $admin->execute('DROP INDEX "' . $schema . '"."idempotency_active_deadline"');
        $request = Request::fromPayload('migration', 'retained', 'body');
        $store = $this->fixture->store();
        $claim = $store->acquire($request, new Policy(60, 120));
        self::assertInstanceOf(Claim::class, $claim);

        $readIndexes = static function () use ($admin, $schema): int {
            $statement = $admin->query("SELECT count(*) FROM pg_catalog.pg_indexes
                WHERE schemaname = :schema AND indexname IN ('idempotency_unknown_identity', 'idempotency_active_deadline')",
                ['schema' => $schema]);
            try {
                return (int) $statement->fetchColumn();
            } finally {
                $statement->close();
            }
        };
        $outer = new Connection($this->fixture->connection(), $schema, 5000);
        $migration = $this->fixture->connection();
        $outer->keyTransaction($request, static function () use ($migration, $schema, $readIndexes): void {
            try {
                Schema::upgradeDiscoveryIndexes($migration, $schema, 100);
                self::fail('Migration bypassed the active transaction locks.');
            } catch (StoreException $error) {
                self::assertMatchesRegularExpression('/SQLSTATE (55P03|57014)/', $error->getMessage());
            }
            self::assertSame(0, $readIndexes());
        });
        // Verify the exact relation lock mode at the first DDL command. A
        // later CREATE INDEX lock is insufficient to guard the validation.
        $real = $migration->getDriver(DatabaseInterface::WRITE);
        $driver = $this->createStub(DriverInterface::class);
        $driver->method('getType')->willReturn('Postgres');
        $driver->method('isReadonly')->willReturn(false);
        $driver->method('getTransactionLevel')->willReturnCallback($real->getTransactionLevel(...));
        $driver->method('beginTransaction')->willReturnCallback($real->beginTransaction(...));
        $driver->method('rollbackTransaction')->willReturnCallback($real->rollbackTransaction(...));
        $driver->method('commitTransaction')->willReturnCallback($real->commitTransaction(...));
        $driver->method('query')->willReturnCallback($real->query(...));
        $checked = 0;
        $driver->method('execute')->willReturnCallback(static function (string $sql, array $parameters = []) use ($real, $clock, $records, &$checked): int {
            if (str_starts_with($sql, 'CREATE INDEX')) {
                $statement = $real->query("SELECT count(*) FROM pg_catalog.pg_locks
                    WHERE pid = pg_catalog.pg_backend_pid() AND granted AND mode = 'ShareRowExclusiveLock'
                    AND relation IN (CAST(:clock AS regclass), CAST(:records AS regclass))",
                    ['clock' => $clock, 'records' => $records]);
                try {
                    self::assertSame(2, (int) $statement->fetchColumn());
                } finally {
                    $statement->close();
                }
                ++$checked;
            }
            return $real->execute($sql, $parameters);
        });
        $database = $this->createMock(DatabaseInterface::class);
        $database->expects(self::atLeastOnce())->method('getDriver')->with(DatabaseInterface::WRITE)->willReturn($driver);

        // A corrupt schema must be rejected before either CREATE INDEX.
        $admin->execute("ALTER TABLE $records ENABLE ROW LEVEL SECURITY");
        try {
            Schema::upgradeDiscoveryIndexes($database, $schema);
            self::fail('Migration accepted an unsupported schema.');
        } catch (StoreException $error) {
            self::assertStringContainsString('permanent', $error->getMessage());
        } finally {
            $admin->execute("ALTER TABLE $records DISABLE ROW LEVEL SECURITY");
        }
        self::assertSame(0, $checked);
        self::assertSame(0, $readIndexes());
        Schema::upgradeDiscoveryIndexes($database, $schema);
        self::assertSame(2, $checked);
        self::assertSame(2, $readIndexes());
        self::assertTrue($store->complete($claim, 'retained'));
        self::assertSame('retained', $store->inspect($request)->payload);
    }

    public function testRecordRelationLockPreventsSchemaChangesAfterCatalogValidation(): void
    {
        $outer = new Connection($this->fixture->connection(), $this->fixture->schema, 5000);
        $other = $this->fixture->connection()->getDriver(DatabaseInterface::WRITE);
        $table = $this->fixture->table();
        $outer->transaction(static function () use ($outer, $other, $table): void {
            $outer->now();
            self::assertTrue($other->beginTransaction());
            try {
                $other->execute("SET LOCAL lock_timeout = '100ms'");
                try {
                    // A SHARE ROW EXCLUSIVE lock is needed for operations such
                    // as CREATE TRIGGER. An AccessShare lock alone is insufficient.
                    $other->execute("LOCK TABLE ONLY $table IN SHARE ROW EXCLUSIVE MODE");
                    self::fail('Concurrent schema change lock was granted after validation.');
                } catch (\Cycle\Database\Exception\DBALException $error) {
                    $previous = $error->getPrevious();
                    self::assertInstanceOf(\PDOException::class, $previous);
                    self::assertSame('55P03', $previous->errorInfo[0] ?? $previous->getCode());
                }
            } finally {
                self::assertTrue($other->rollbackTransaction());
            }
        });
        self::assertTrue($other->beginTransaction());
        try {
            // The very same lock must be obtainable once the guarded operation
            // has committed; the timeout above must not be a permanent failure.
            $other->execute("SET LOCAL lock_timeout = '1s'");
            $other->execute("LOCK TABLE ONLY $table IN SHARE ROW EXCLUSIVE MODE");
        } finally {
            self::assertTrue($other->rollbackTransaction());
        }
    }

    public static function connectionProfiles(): iterable
    {
        yield 'borrowed' => [false];
        yield 'dedicated' => [true];
    }

    #[DataProvider('connectionProfiles')]
    public function testAllSafetySettingsAreEffectiveInsideTransaction(bool $dedicated): void
    {
        $database = $dedicated ? $this->fixture->dedicatedConnection() : $this->fixture->connection();
        $driver = $database->getDriver(DatabaseInterface::WRITE);
        $driver->execute("SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY");
        $driver->execute("SET search_path = public, pg_catalog");
        $driver->execute("SET statement_timeout = '19s'");
        $driver->execute("SET lock_timeout = '11s'");
        $driver->execute("SET synchronous_commit = off");
        $driver->execute("SET row_security = on");
        $connection = new Connection($database, $this->fixture->schema, 1000);

        $read = static function () use ($driver): array {
            $statement = $driver->query("SELECT current_setting('transaction_isolation') AS isolation,
                current_setting('transaction_read_only') AS readonly,
                current_setting('search_path') AS path, current_setting('statement_timeout') AS statement_timeout,
                current_setting('lock_timeout') AS lock_timeout, current_setting('synchronous_commit') AS synchronous_commit,
                current_setting('row_security') AS row_security");
            try {
                $row = $statement->fetch();
                self::assertIsArray($row);
                return $row;
            } finally {
                $statement->close();
            }
        };
        $before = $read();
        $inside = $connection->transaction($read);
        self::assertSame([
            'isolation' => 'read committed', 'readonly' => 'off',
            'path' => 'pg_catalog, pg_temp', 'statement_timeout' => '1s',
            'lock_timeout' => '1s', 'synchronous_commit' => 'on', 'row_security' => 'off',
        ], $inside);
        self::assertSame($before, $read());
    }

    #[DataProvider('connectionProfiles')]
    public function testSessionSettingsAreRestoredAfterCommitAndRollback(bool $dedicated): void
    {
        $database = $dedicated ? $this->fixture->dedicatedConnection() : $this->fixture->connection();
        $driver = $database->getDriver(DatabaseInterface::WRITE);
        $driver->execute("SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY");
        $driver->execute("SET search_path = public, pg_catalog");
        $driver->execute("SET statement_timeout = '19s'");
        $driver->execute("SET lock_timeout = '11s'");
        $driver->execute("SET synchronous_commit = off");
        $driver->execute("SET row_security = on");
        $readSettings = static function () use ($driver): array {
            $statement = $driver->query("SELECT current_setting('default_transaction_isolation') AS isolation,
                current_setting('default_transaction_read_only') AS readonly,
                current_setting('search_path') AS path, current_setting('statement_timeout') AS statement_timeout,
                current_setting('lock_timeout') AS lock_timeout, current_setting('synchronous_commit') AS synchronous_commit,
                current_setting('row_security') AS row_security");
            try {
                $row = $statement->fetch();
                self::assertIsArray($row);
                return $row;
            } finally {
                $statement->close();
            }
        };
        $before = $readSettings();
        self::assertSame('repeatable read', $before['isolation']);
        self::assertSame('on', $before['readonly']);
        self::assertSame('off', $before['synchronous_commit']);

        $store = new PostgresStore($database, $this->fixture->schema, 5000, 0);
        $request = Request::fromPayload('scope', 'session-settings', 'body');
        $claim = $store->acquire($request, new Policy(60, 120));
        self::assertInstanceOf(Claim::class, $claim);
        self::assertSame($before, $readSettings());
        try {
            $store->complete($claim, 'too large');
            self::fail('The zero result budget must reject a non-empty result.');
        } catch (StoreException $e) {
            self::assertStringContainsString('payload limit', $e->getMessage());
        }
        self::assertSame($before, $readSettings());
        self::assertTrue($store->complete($claim, ''));
        self::assertSame($before, $readSettings());
    }

    public function testDedicatedNonSuperuserRoleCanUseEveryStorageCapability(): void
    {
        $admin = $this->fixture->driver();
        $check = $admin->query("SELECT CASE WHEN rolsuper THEN 1 ELSE 0 END
            FROM pg_catalog.pg_roles WHERE rolname = current_user");
        try {
            $canCreateRole = (int) $check->fetchColumn() === 1;
        } finally {
            $check->close();
        }
        // The isolated CI service is a superuser. Preserve support for a
        // locally supplied disposable database without cluster-wide role DDL.
        if (!$canCreateRole) {
            if (getenv('GITHUB_ACTIONS') === 'true') {
                self::fail('CI must exercise the restricted-role integration case.');
            }
            self::markTestSkipped('This role-creation fixture needs an isolated PostgreSQL superuser.');
        }

        $role = '"' . $this->fixture->schema . '_worker"';
        $schema = '"' . $this->fixture->schema . '"';
        $records = $this->fixture->table();
        $clock = $this->fixture->table('idempotency_clock');
        $database = $this->fixture->connection();
        $driver = $database->getDriver(DatabaseInterface::WRITE);
        $admin->execute("CREATE ROLE $role NOLOGIN NOSUPERUSER NOBYPASSRLS NOCREATEDB NOCREATEROLE");
        try {
            $admin->execute("GRANT USAGE ON SCHEMA $schema TO $role");
            $admin->execute("GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE $records, $clock TO $role");
            $driver->execute("SET ROLE $role");
            try {
                $check = $driver->query("SELECT CASE WHEN rolsuper OR rolbypassrls THEN 1 ELSE 0 END
                    FROM pg_catalog.pg_roles WHERE rolname = current_user");
                try {
                    self::assertSame(0, (int) $check->fetchColumn());
                } finally {
                    $check->close();
                }
                $this->fixture->advance(86400);
                $store = new PostgresStore($database, $this->fixture->schema);
                $request = Request::fromPayload('restricted', 'operation', 'input');
                $policy = new Policy(60, 120);
                $claim = $store->acquire($request, $policy);
                self::assertInstanceOf(Claim::class, $claim);
                self::assertInstanceOf(InProgress::class, $store->inspect($request));
                self::assertTrue($store->renew($claim));
                self::assertTrue($store->markUnknown($claim));
                self::assertEquals([$claim->attempt], $store->findUnknown());
                self::assertTrue($store->resolveRetryable($claim->attempt));

                $replacement = $store->acquire($request, $policy);
                self::assertInstanceOf(Claim::class, $replacement);
                self::assertFalse($store->complete($claim, 'stale owner'));
                self::assertTrue($store->abandon($replacement));
                $third = $store->acquire($request, $policy);
                self::assertInstanceOf(Claim::class, $third);
                self::assertTrue($store->markUnknown($third));
                self::assertTrue($store->resolveCompleted($third->attempt, "\0\xff"));
                $result = $store->acquire($request, $policy);
                self::assertInstanceOf(Completed::class, $result);
                self::assertSame("\0\xff", $result->payload);
                $this->fixture->advance(120);
                self::assertSame(1, $store->pruneExpired());
                self::assertNull($store->inspect($request));
            } finally {
                $driver->execute('RESET ROLE');
            }
        } finally {
            $admin->execute("REVOKE ALL ON TABLE $records, $clock FROM $role");
            $admin->execute("REVOKE ALL ON SCHEMA $schema FROM $role");
            $admin->execute("DROP ROLE $role");
        }
    }

    public function testRecordReadsOnlyTransferResultBytesAndOwnershipWhenRequired(): void
    {
        $this->fixture->advance(86400);
        $policy = new Policy(60, 120);
        $request = Request::fromPayload('projection', 'result', 'input');
        $conflict = Request::fromPayload('projection', 'result', 'other input');
        $payload = str_repeat("\0\xff", 65536);
        $claim = $this->fixture->store()->acquire($request, $policy);
        self::assertInstanceOf(Claim::class, $claim);

        // Observe actual PostgreSQL result rows, not SQL spelling or timing.
        // Leave the normal transaction, storage, and commit path intact.
        $projections = [];
        $real = $this->fixture->connection()->getDriver(DatabaseInterface::WRITE);
        $driver = $this->createStub(DriverInterface::class);
        $driver->method('getType')->willReturn('Postgres');
        $driver->method('isReadonly')->willReturn(false);
        $driver->method('getTransactionLevel')->willReturnCallback($real->getTransactionLevel(...));
        $driver->method('beginTransaction')->willReturnCallback($real->beginTransaction(...));
        $driver->method('rollbackTransaction')->willReturnCallback($real->rollbackTransaction(...));
        $driver->method('commitTransaction')->willReturnCallback($real->commitTransaction(...));
        $driver->method('execute')->willReturnCallback($real->execute(...));
        $table = $this->fixture->table();
        $driver->method('query')->willReturnCallback(function (string $sql, array $parameters = []) use ($real, $table, &$projections): StatementInterface {
            $statement = $real->query($sql, $parameters);
            if (!str_contains($sql, "FROM ONLY $table") || !isset($parameters['scope'], $parameters['key'])) {
                return $statement;
            }
            $observed = $this->createStub(StatementInterface::class);
            $observed->method('fetch')->willReturnCallback(static function () use ($statement, &$projections): mixed {
                $row = $statement->fetch();
                if (is_array($row)) {
                    self::assertArrayHasKey('token_hash', $row);
                    self::assertArrayHasKey('payload', $row);
                    $projections[] = [$row['state'], $row['token_hash'], $row['payload']];
                }
                return $row;
            });
            $observed->method('close')->willReturnCallback($statement->close(...));
            return $observed;
        });
        $database = $this->createMock(DatabaseInterface::class);
        $database->expects(self::once())->method('getDriver')->with(DatabaseInterface::WRITE)->willReturn($driver);
        $store = new PostgresStore($database, $this->fixture->schema);
        $hash = hash('sha256', $claim->token());

        self::assertInstanceOf(InProgress::class, $store->inspect($request));
        self::assertInstanceOf(InProgress::class, $store->acquire($request, $policy));
        self::assertTrue($store->renew($claim));
        self::assertTrue($store->complete($claim, $payload));

        $result = $store->inspect($request);
        self::assertInstanceOf(Completed::class, $result);
        self::assertSame($payload, $result->payload);
        self::assertEquals($result, $store->acquire($request, $policy));
        self::assertSame(Conflict::FingerprintMismatch, $store->inspect($conflict));
        self::assertSame(Conflict::FingerprintMismatch, $store->acquire($conflict, $policy));
        self::assertFalse($store->complete($claim, 'stale owner'));
        self::assertFalse($store->resolveCompleted($claim->attempt, 'stale recovery'));

        $this->fixture->advance(120);
        self::assertNull($store->inspect($request));
        $replacement = $store->acquire($request, $policy);
        self::assertInstanceOf(Claim::class, $replacement);
        self::assertTrue($store->markUnknown($replacement));
        self::assertTrue($store->resolveCompleted($replacement->attempt, 'recovered'));

        $replacementHash = hash('sha256', $replacement->token());
        $expected = [
            ['active', null, false], ['active', null, false],
            ['active', $hash, false], ['active', $hash, false],
            ['completed', null, true], ['completed', null, true],
            ['completed', null, false], ['completed', null, false],
            ['completed', null, false], ['completed', null, false],
            ['completed', null, false], ['completed', null, false],
            ['active', $replacementHash, false], ['unknown', $replacementHash, false],
        ];
        self::assertCount(count($expected), $projections);
        foreach ($expected as $index => [$state, $owner, $resultBytes]) {
            self::assertSame($state, $projections[$index][0], "Read $index: state");
            self::assertSame($owner, $projections[$index][1], "Read $index: owner projection");
            if ($resultBytes) {
                self::assertIsString($projections[$index][2]);
                self::assertSame($payload, base64_decode($projections[$index][2], true), "Read $index: exact result");
            } else {
                self::assertNull($projections[$index][2], "Read $index: unnecessary result projection");
            }
        }
        $recovered = $this->fixture->store()->inspect($request);
        self::assertInstanceOf(Completed::class, $recovered);
        self::assertSame('recovered', $recovered->payload);
    }

    public function testUnexpectedInsertCannotReplaceAnotherAttempt(): void
    {
        $request = Request::fromPayload('scope', 'insert-guard', 'body');
        $other = new Claim(new Attempt($request, bin2hex(random_bytes(16))), bin2hex(random_bytes(32)));
        $injected = false;
        $table = $this->fixture->table();
        $store = $this->interceptExecute(function (string $sql) use ($table, $other, &$injected): void {
            if (!str_contains($sql, "INSERT INTO $table") || $injected) {
                return;
            }
            // Deliberately bypass the adapter's clock lock to simulate a storage
            // invariant violation. This is not a supported application write.
            $request = $other->attempt->request;
            $changed = $this->fixture->driver()->execute("INSERT INTO $table
                (scope, operation_key, fingerprint, attempt, token_hash, state, deadline, lease_seconds, retention_seconds, payload)
                VALUES (decode(:scope, 'hex'), decode(:key, 'hex'), :fingerprint, :attempt, :hash, 'active',
                    floor(extract(epoch FROM clock_timestamp()))::bigint + 3600, 3600, 120, NULL)", [
                'scope' => bin2hex($request->scope), 'key' => bin2hex($request->key),
                'fingerprint' => $request->fingerprint, 'attempt' => $other->attempt->id,
                'hash' => hash('sha256', $other->token()),
            ]);
            $injected = $changed === 1;
        });
        $calls = 0;
        try {
            (new Executor($store, new Policy(60, 120)))->execute($request, static function () use (&$calls): string {
                ++$calls;
                return 'must not run';
            });
            self::fail('The new attempt was overwritten.');
        } catch (StoreException $e) {
            self::assertStringContainsString('exactly one acquired record', $e->getMessage());
        }
        self::assertTrue($injected);
        self::assertSame(0, $calls);
        $fresh = $this->fixture->store();
        self::assertInstanceOf(InProgress::class, $fresh->inspect($request));
        self::assertTrue($fresh->complete($other, 'verified'));
        $result = $fresh->inspect($request);
        self::assertInstanceOf(Completed::class, $result);
        self::assertSame('verified', $result->payload);
    }

    public function testUnexpectedOwnerChangeCannotSettleWithTheOldCredential(): void
    {
        $request = Request::fromPayload('scope', 'owner-guard', 'body');
        $fresh = $this->fixture->store();
        $claim = $fresh->acquire($request, new Policy(60, 120));
        self::assertInstanceOf(Claim::class, $claim);
        $other = new Claim($claim->attempt, bin2hex(random_bytes(32)));
        $injected = false;
        $table = $this->fixture->table();
        $store = $this->interceptExecute(function (string $sql) use ($table, $other, &$injected): void {
            if (!str_contains($sql, "UPDATE ONLY $table SET state = :state") || $injected) {
                return;
            }
            $changed = $this->fixture->driver()->execute("UPDATE $table SET token_hash = :hash WHERE attempt = :attempt", [
                'hash' => hash('sha256', $other->token()), 'attempt' => $other->attempt->id,
            ]);
            $injected = $changed === 1;
        });
        try {
            $store->complete($claim, 'stale owner');
            self::fail('The stale token overwrote a changed owner.');
        } catch (StoreException $e) {
            self::assertStringContainsString('exactly one settled record', $e->getMessage());
        }
        self::assertTrue($injected);
        self::assertFalse($fresh->complete($claim, 'old'));
        self::assertTrue($fresh->complete($other, 'new'));
        $result = $fresh->inspect($request);
        self::assertInstanceOf(Completed::class, $result);
        self::assertSame('new', $result->payload);
    }

    /** @param callable(string):void $beforeExecute */
    private function interceptExecute(callable $beforeExecute): PostgresStore
    {
        $real = $this->fixture->connection()->getDriver(DatabaseInterface::WRITE);
        $driver = $this->createStub(DriverInterface::class);
        $driver->method('getType')->willReturn('Postgres');
        $driver->method('isReadonly')->willReturn(false);
        $driver->method('getTransactionLevel')->willReturnCallback($real->getTransactionLevel(...));
        $driver->method('beginTransaction')->willReturnCallback($real->beginTransaction(...));
        $driver->method('rollbackTransaction')->willReturnCallback($real->rollbackTransaction(...));
        $driver->method('commitTransaction')->willReturnCallback($real->commitTransaction(...));
        $driver->method('query')->willReturnCallback($real->query(...));
        $driver->method('execute')->willReturnCallback(static function (string $sql, array $parameters = []) use ($real, $beforeExecute): int {
            $beforeExecute($sql);
            return $real->execute($sql, $parameters);
        });
        $database = $this->createMock(DatabaseInterface::class);
        $database->expects(self::atLeastOnce())->method('getDriver')->with(DatabaseInterface::WRITE)->willReturn($driver);
        return new PostgresStore($database, $this->fixture->schema);
    }
}
