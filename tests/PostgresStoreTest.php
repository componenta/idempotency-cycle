<?php
declare(strict_types=1);

namespace Componenta\Idempotency\Cycle\Tests;

use Componenta\Idempotency\{Attempt, Claim, Completed, Conflict, Executor, InProgress, Policy, Request, RetentionDeadline, Retryable, StoreException, Unknown};
use Componenta\Idempotency\Cycle\{DedicatedDatabaseFactory, PostgresStore, Schema};
use Componenta\Idempotency\Cycle\Tests\Support\Process;
use Cycle\Database\DatabaseInterface;
use PHPUnit\Framework\TestCase;

final class PostgresStoreTest extends TestCase
{
    private Fixture $fixture;
    private Policy $policy;

    protected function setUp(): void
    {
        $this->fixture = new Fixture();
        $this->policy = new Policy(60, 120);
    }

    protected function tearDown(): void
    {
        $this->fixture->close();
    }

    public function testDedicatedFactorySupportsAllStoreCapabilitiesOnIndependentConnections(): void
    {
        $dsn = (string) getenv('IDEMPOTENCY_TEST_DSN');
        $user = (string) (getenv('IDEMPOTENCY_TEST_USER') ?: 'idempotency_test');
        $password = getenv('IDEMPOTENCY_TEST_PASSWORD');
        $first = DedicatedDatabaseFactory::create($dsn, $user, $password === false ? null : $password);
        $second = DedicatedDatabaseFactory::create($dsn, $user, $password === false ? null : $password);
        $firstDriver = $first->getDriver(DatabaseInterface::WRITE);
        $secondDriver = $second->getDriver(DatabaseInterface::WRITE);
        try {
            $this->fixture->advance(86400);
            $store = new PostgresStore($first, $this->fixture->schema);
            $fresh = new PostgresStore($second, $this->fixture->schema);
            $request = Request::fromPayload("scope\0", "key\xff", 'body');
            $claim = $store->acquire($request, new Policy(60, 120));
            self::assertInstanceOf(Claim::class, $claim);
            self::assertInstanceOf(InProgress::class, $fresh->inspect($request));
            self::assertTrue($store->markUnknown($claim));
            self::assertEquals([$claim->attempt], $fresh->findUnknown());
            self::assertTrue($fresh->resolveCompleted($claim->attempt, "\0\xff"));
            $result = $store->acquire($request, new Policy(1, 1));
            self::assertInstanceOf(Completed::class, $result);
            self::assertSame("\0\xff", $result->payload);
            $this->fixture->advance(120);
            self::assertSame(1, $store->pruneExpired());
            self::assertNull($fresh->inspect($request));
            $one = $firstDriver->query('SELECT pg_backend_pid()');
            $two = $secondDriver->query('SELECT pg_backend_pid()');
            try {
                self::assertNotSame((int) $one->fetchColumn(), (int) $two->fetchColumn());
            } finally {
                $one->close();
                $two->close();
            }
        } finally {
            $firstDriver->disconnect();
            $secondDriver->disconnect();
        }
    }

    public function testNativeBinaryWritesInteroperateWithBorrowedDriversForEveryByteAndEmptyResult(): void
    {
        $dsn = (string) getenv('IDEMPOTENCY_TEST_DSN');
        $user = (string) (getenv('IDEMPOTENCY_TEST_USER') ?: 'idempotency_test');
        $password = getenv('IDEMPOTENCY_TEST_PASSWORD');
        $database = DedicatedDatabaseFactory::create($dsn, $user, $password === false ? null : $password);
        $driver = $database->getDriver(DatabaseInterface::WRITE);
        try {
            $native = new PostgresStore($database, $this->fixture->schema, maxPayloadBytes: 131072);
            $borrowed = $this->fixture->store();
            $policy = new Policy(60, 120);
            $allBytes = implode('', array_map(chr(...), range(0, 255)));
            foreach (['', "0", "\\'\"\0\xff", $allBytes, str_repeat($allBytes, 512)] as $i => $payload) {
                $request = Request::fromPayload('native', (string) $i, 'body');
                $claim = $native->acquire($request, $policy);
                self::assertInstanceOf(Claim::class, $claim);
                if ($i % 2 === 0) {
                    self::assertTrue($native->complete($claim, $payload));
                } else {
                    self::assertTrue($native->markUnknown($claim));
                    self::assertTrue($native->resolveCompleted($claim->attempt, $payload));
                }
                $replay = $borrowed->acquire($request, $policy);
                self::assertInstanceOf(Completed::class, $replay);
                self::assertSame($payload, $replay->payload);
                $reverse = Request::fromPayload('borrowed', (string) $i, 'body');
                $old = $borrowed->acquire($reverse, $policy);
                self::assertInstanceOf(Claim::class, $old);
                self::assertTrue($borrowed->complete($old, $payload));
                $replay = $native->acquire($reverse, $policy);
                self::assertInstanceOf(Completed::class, $replay);
                self::assertSame($payload, $replay->payload);
            }
            $request = Request::fromPayload('native', 'too-large', 'body');
            $claim = $native->acquire($request, $policy);
            self::assertInstanceOf(Claim::class, $claim);
            try {
                $native->complete($claim, str_repeat('x', 131073));
                self::fail('Oversized binary parameter was accepted.');
            } catch (StoreException $error) {
                self::assertStringContainsString('payload limit', $error->getMessage());
            }
            self::assertInstanceOf(InProgress::class, $borrowed->inspect($request));
            self::assertTrue($native->complete($claim, ''));
        } finally {
            $driver->disconnect();
        }
    }

    public function testBorrowedEmulatedPreparesUseThePortableBinaryTransport(): void
    {
        $database = $this->fixture->connection(emulated: true);
        $driver = $database->getDriver(DatabaseInterface::WRITE);
        self::assertTrue($driver->__debugInfo()['options']->connection->getOptions()[\PDO::ATTR_EMULATE_PREPARES]);
        $store = new PostgresStore($database, $this->fixture->schema);
        $payload = "\0\xff'\"\\\0" . implode('', array_map(chr(...), range(0, 255)));
        $request = Request::fromPayload('emulated', "binary\0key", 'input');
        $claim = $store->acquire($request, $this->policy);
        self::assertInstanceOf(Claim::class, $claim);
        self::assertTrue($store->complete($claim, $payload));
        $fresh = new PostgresStore($this->fixture->dedicatedConnection(), $this->fixture->schema);
        self::assertSame($payload, $fresh->inspect($request)->payload);
    }

    public function testDedicatedDefaultSessionTimeoutsAreEffective(): void
    {
        $driver = $this->fixture->dedicatedConnection()->getDriver(DatabaseInterface::WRITE);
        $statement = $driver->query("SELECT current_setting('statement_timeout') AS statement_timeout,
            current_setting('idle_in_transaction_session_timeout') AS idle_timeout");
        try {
            self::assertSame(['statement_timeout' => '5s', 'idle_timeout' => '30s'], $statement->fetch());
        } finally {
            $statement->close();
        }
    }

    public function testDedicatedStatementFailureNeverInterpolatesBoundValues(): void
    {
        $database = $this->fixture->dedicatedConnection();
        $driver = $database->getDriver(DatabaseInterface::WRITE);
        // Conversion failure is independent of the content of this parameter.
        $query = 'SELECT CAST(:payload AS bigint)';
        $payload = 'idempotency-private-value-6e8ac';
        try {
            $statement = $driver->query($query, ['payload' => $payload]);
            $statement->close();
            self::fail('Invalid conversion was accepted.');
        } catch (\Cycle\Database\Exception\StatementException $error) {
            self::assertSame($query, $error->getQuery());
            self::assertStringNotContainsString($payload, $error->getQuery());
            $previous = $error->getPrevious();
            self::assertInstanceOf(\PDOException::class, $previous);
            self::assertSame('22P02', $previous->errorInfo[0] ?? $previous->getCode());
        }
        // A server-side statement failure outside a transaction does not poison
        // the connection. The adapter can use it for the next operation.
        $store = new PostgresStore($database, $this->fixture->schema);
        $request = Request::fromPayload('faults', 'uninterpolated', 'input');
        self::assertInstanceOf(Claim::class, $store->acquire($request, $this->policy));
    }

    public function testDedicatedSessionHasFiniteTimeoutsOutsideStoreTransactions(): void
    {
        $dsn = (string) getenv('IDEMPOTENCY_TEST_DSN');
        $user = (string) (getenv('IDEMPOTENCY_TEST_USER') ?: 'idempotency_test');
        $password = getenv('IDEMPOTENCY_TEST_PASSWORD');
        $database = DedicatedDatabaseFactory::create($dsn, $user, $password === false ? null : $password,
            statementTimeoutMilliseconds: 150, connectTimeoutSeconds: 3, idleTransactionTimeoutMilliseconds: 10000);
        $driver = $database->getDriver(DatabaseInterface::WRITE);
        try {
            $read = static function (string $sql) use ($driver): mixed {
                $statement = $driver->query($sql);
                try {
                    return $statement->fetchColumn();
                } finally {
                    $statement->close();
                }
            };
            self::assertSame('150ms', $read('SHOW statement_timeout'));
            self::assertSame('10s', $read('SHOW idle_in_transaction_session_timeout'));
            // Even the query currently executing must not create a named
            // server-side prepared statement on the uncached connection.
            self::assertSame(0, (int) $read('SELECT count(*) FROM pg_catalog.pg_prepared_statements'));
            $store = new PostgresStore($database, $this->fixture->schema);
            $request = Request::fromPayload('timeouts', 'baseline', 'input');
            self::assertInstanceOf(Claim::class, $store->acquire($request, new Policy(60, 120)));
            self::assertSame('150ms', $read('SHOW statement_timeout'));
            try {
                $read('SELECT pg_sleep(1)');
                self::fail('Session timeout did not cancel the statement.');
            } catch (\Cycle\Database\Exception\DBALException $error) {
                self::assertStringContainsString('statement timeout', $error->getMessage());
            }
            self::assertInstanceOf(InProgress::class, $store->inspect($request));
        } finally {
            $driver->disconnect();
        }
    }

    public function testMaximumLeaseExpiresButTerminalMaxIsReservedForIndefiniteRetention(): void
    {
        $this->fixture->driver()->execute("UPDATE " . $this->fixture->table('idempotency_clock')
            . " SET observed = :now", ['now' => PHP_INT_MAX - 2]);
        $store = $this->fixture->store();
        $request = Request::fromPayload('boundary', 'maximum-deadline', 'body');
        $claim = $store->acquire($request, new Policy(2, 2));
        $active = $store->acquire(Request::fromPayload('boundary', 'active', 'body'), new Policy(2, 2));
        $finite = $store->acquire(Request::fromPayload('boundary', 'finite', 'body'), new Policy(2, 1));
        self::assertInstanceOf(Claim::class, $claim);
        self::assertInstanceOf(Claim::class, $active);
        self::assertInstanceOf(Claim::class, $finite);
        self::assertSame(PHP_INT_MAX, $store->inspect($request)->leaseUntil);
        self::assertTrue($store->complete($claim, 'result'));
        self::assertTrue($store->complete($finite, 'finite'));
        self::assertSame(RetentionDeadline::NEVER, $store->inspect($request)->expiresAt);
        $this->fixture->advance(1);
        self::assertNull($store->inspect($finite->attempt->request));
        self::assertSame(1, $store->pruneExpired());
        self::assertInstanceOf(InProgress::class, $store->inspect($active->attempt->request));
        $this->fixture->advance(1);
        self::assertInstanceOf(Unknown::class, $store->inspect($active->attempt->request));
        self::assertFalse($store->renew($active));
        self::assertTrue($store->resolveCompleted($active->attempt, 'late'));
        self::assertSame('late', $store->inspect($active->attempt->request)->payload);
        self::assertSame(0, $store->pruneExpired());
        self::assertSame('result', $store->acquire($request, new Policy(1, 1))->payload);
        self::assertSame(Conflict::FingerprintMismatch, $store->acquire(
            Request::fromPayload('boundary', 'maximum-deadline', 'different'), new Policy(1, 1)));
        $this->expectException(StoreException::class);
        $this->expectExceptionMessage('Timestamp overflow');
        $store->acquire(Request::fromPayload('boundary', 'new', 'body'), new Policy(1, 1));
    }

    public function testDefaultAndMaximumBatchAndPayloadConfiguration(): void
    {
        $store = new PostgresStore($this->fixture->connection(), $this->fixture->schema);
        self::assertSame(16777216, $store->__debugInfo()['maxPayloadBytes']);
        self::assertSame([], $store->findUnknown(1000));
        self::assertSame(0, $store->pruneExpired(1000));
        foreach (['findUnknown', 'pruneExpired'] as $method) {
            try {
                $store->$method(1001);
                self::fail('Default batch maximum was exceeded.');
            } catch (\InvalidArgumentException) {
                self::assertSame([], $store->findUnknown());
            }
        }
        $maximum = new PostgresStore($this->fixture->connection(), $this->fixture->schema,
            maxPayloadBytes: 67108864, maxBatchSize: 10000);
        self::assertSame(67108864, $maximum->__debugInfo()['maxPayloadBytes']);
        self::assertSame([], $maximum->findUnknown(10000));
        self::assertSame(0, $maximum->pruneExpired(10000));
    }

    public function testInstallationCreatesMaintenanceAndSplitDiscoveryIndexes(): void
    {
        $statement = $this->fixture->driver()->query(
            "SELECT indexname FROM pg_catalog.pg_indexes WHERE schemaname = :schema",
            ['schema' => $this->fixture->schema],
        );
        try {
            $indexes = array_column($statement->fetchAll(), 'indexname');
        } finally {
            $statement->close();
        }
        self::assertContains('idempotency_terminal_expiry', $indexes);
        self::assertContains('idempotency_unresolved_identity', $indexes);
        self::assertContains('idempotency_unknown_identity', $indexes);
        self::assertContains('idempotency_active_deadline', $indexes);
    }

    public function testDiscoveryIndexUpgradePreservesRecordsAndMixedStatePagination(): void
    {
        $this->fixture->advance(86400);
        $schema = $this->fixture->schema;
        $driver = $this->fixture->driver();
        // Simulate an existing installation without the new indexes.
        $driver->execute('DROP INDEX "' . $schema . '"."idempotency_unknown_identity"');
        $driver->execute('DROP INDEX "' . $schema . '"."idempotency_active_deadline"');
        $store = $this->fixture->store();
        $expected = [];
        foreach (["\0", 'a', "a\0", 'aa', "\xff"] as $i => $scope) {
            $claim = $store->acquire(Request::fromPayload($scope, "\0", 'input'), new Policy(2, 120));
            self::assertInstanceOf(Claim::class, $claim);
            if ($i % 2 === 0) {
                self::assertTrue($store->markUnknown($claim));
            }
            $expected[] = $claim->attempt;
        }
        $this->fixture->advance(2);
        $live = $store->acquire(Request::fromPayload('live', 'key', 'input'), new Policy(60, 120));
        self::assertInstanceOf(Claim::class, $live);
        $check = static function () use ($store, $expected): void {
            $actual = [];
            $cursor = null;
            do {
                $page = $store->findUnknown(2, $cursor);
                foreach ($page as $attempt) {
                    $actual[] = $attempt;
                    $cursor = $attempt->request;
                }
            } while (count($page) === 2);
            self::assertEquals($expected, $actual);
        };
        $check(); // Same semantics on the old physical schema.
        Schema::upgradeDiscoveryIndexes($this->fixture->connection(), $schema);
        $check();
        self::assertInstanceOf(InProgress::class, $store->inspect($live->attempt->request));
        self::assertTrue($store->complete($live, 'verified'));
        try {
            Schema::upgradeDiscoveryIndexes($this->fixture->connection(), $schema);
            self::fail('A duplicate one-time migration was accepted.');
        } catch (StoreException) {
            $check();
            self::assertSame('verified', $store->inspect($live->attempt->request)->payload);
        }
    }

    public function testDefaultDiscoveryAndCleanupBatchSizeIsExactlyOneHundred(): void
    {
        // Seed valid rows efficiently. This exercises the real SQL default LIMIT
        // and cursor rather than relying on an empty or single-record result.
        $this->fixture->advance(86400);
        $table = $this->fixture->table();
        $clock = $this->fixture->table('idempotency_clock');
        $this->fixture->driver()->execute("INSERT INTO $table
            (scope, operation_key, fingerprint, attempt, token_hash, state, deadline, lease_seconds, retention_seconds, payload)
            SELECT decode('61', 'hex'), convert_to(lpad(i::text, 3, '0'), 'UTF8'), repeat('a',64),
                lpad(to_hex(i),32,'0'), repeat('b',64), 'unknown', observed, 60, 120, NULL
            FROM generate_series(1,101) AS g(i), $clock");
        $this->fixture->driver()->execute("INSERT INTO $table
            (scope, operation_key, fingerprint, attempt, token_hash, state, deadline, lease_seconds, retention_seconds, payload)
            SELECT decode('62', 'hex'), convert_to(lpad(i::text, 3, '0'), 'UTF8'), repeat('a',64),
                lpad(to_hex(i+101),32,'0'), NULL, 'retryable', observed, 60, 120, NULL
            FROM generate_series(1,101) AS g(i), $clock");
        $store = $this->fixture->store();
        $first = $store->findUnknown();
        self::assertCount(100, $first);
        self::assertSame('001', $first[0]->request->key);
        self::assertSame('100', $first[99]->request->key);
        $last = $store->findUnknown(after: $first[99]->request);
        self::assertCount(1, $last);
        self::assertSame('101', $last[0]->request->key);
        self::assertSame([], $store->findUnknown(after: $last[0]->request));
        self::assertSame(100, $store->pruneExpired());
        self::assertSame(1, $store->pruneExpired());
        self::assertSame(0, $store->pruneExpired());
        self::assertEquals($first, $store->findUnknown());
        self::assertEquals($last, $store->findUnknown(after: $first[99]->request));
    }

    public function testAdministrativeLimitsAreRejectedWithoutTouchingRecords(): void
    {
        $store = new PostgresStore($this->fixture->connection(), $this->fixture->schema, maxBatchSize: 100);
        $request = Request::fromPayload('limits', 'unknown', 'input');
        $claim = $store->acquire($request, new Policy(60, 120));
        self::assertInstanceOf(Claim::class, $claim);
        self::assertTrue($store->markUnknown($claim));
        foreach ([0, -1, 101, PHP_INT_MAX] as $limit) {
            foreach (['findUnknown', 'pruneExpired'] as $method) {
                try {
                    $store->$method($limit);
                    self::fail('Out-of-range limit was accepted.');
                } catch (\InvalidArgumentException) {
                    self::assertInstanceOf(Unknown::class, $store->inspect($request));
                }
            }
        }
        self::assertEquals([$claim->attempt], $store->findUnknown(100));
        self::assertEquals([$claim->attempt], $store->findUnknown());
        self::assertSame(0, $store->pruneExpired(100));
        self::assertSame(0, $store->pruneExpired());
        foreach ([99, 10001, PHP_INT_MAX] as $maximum) {
            try {
                new PostgresStore($this->fixture->connection(), $this->fixture->schema, maxBatchSize: $maximum);
                self::fail('Out-of-range batch size was accepted.');
            } catch (\InvalidArgumentException) {
                self::assertInstanceOf(Unknown::class, $store->inspect($request));
            }
        }
    }

    public function testDatabaseFailureDoesNotExposeRawSqlOrPayloadAndAllowsConfirmedRollbackReuse(): void
    {
        $store = $this->fixture->store();
        $request = Request::fromPayload('diagnostics', 'sensitive', 'input');
        $claim = $store->acquire($request, new Policy(60, 120));
        self::assertInstanceOf(Claim::class, $claim);
        $secret = "private-result\0\xff";
        // Force a real PostgreSQL CHECK violation with a binary result. The driver
        // normally includes the interpolated SQL and the failing row in its error.
        $this->fixture->driver()->execute("ALTER TABLE " . $this->fixture->table()
            . " ADD CHECK (payload IS NULL OR payload <> decode('" . bin2hex($secret) . "', 'hex'))");
        try {
            $store->complete($claim, $secret);
            self::fail('The database constraint must reject the result.');
        } catch (StoreException $error) {
            self::assertStringContainsString('SQLSTATE 23514', $error->getMessage());
            for ($cause = $error; $cause !== null; $cause = $cause->getPrevious()) {
                self::assertNotInstanceOf(\Cycle\Database\Exception\DBALException::class, $cause);
                self::assertNotInstanceOf(\PDOException::class, $cause);
                self::assertStringNotContainsString('private-result', $cause->getMessage());
                self::assertStringNotContainsString(bin2hex($secret), $cause->getMessage());
                self::assertStringNotContainsString(base64_encode($secret), $cause->getMessage());
            }
        }
        self::assertInstanceOf(InProgress::class, $store->inspect($request));
        self::assertTrue($store->complete($claim, 'safe result'));
        $result = $store->inspect($request);
        self::assertInstanceOf(Completed::class, $result);
        self::assertSame('safe result', $result->payload);
    }

    public function testDurableReplayAndConflictAreBinaryExact(): void
    {
        $a = $this->fixture->store();
        $b = $this->fixture->store();
        $request = Request::fromPayload("\0\xffScope", "a\0\x80", 'body');
        $claim = $a->acquire($request, $this->policy);
        self::assertInstanceOf(Claim::class, $claim);
        self::assertInstanceOf(InProgress::class, $b->acquire($request, new Policy(1, 1)));
        $payload = "\x00\xff\r\n" . random_bytes(100);
        self::assertTrue($a->complete($claim, $payload));
        $result = $b->acquire($request, $this->policy);
        self::assertInstanceOf(Completed::class, $result);
        self::assertSame($payload, $result->payload);
        self::assertSame(Conflict::FingerprintMismatch, $b->acquire(
            Request::fromPayload($request->scope, $request->key, 'different'), $this->policy));
        self::assertInstanceOf(Claim::class, $b->acquire(
            Request::fromPayload("\0\xffscope", $request->key, 'body'), $this->policy));
        self::assertFalse($a->complete($claim, 'overwrite'));
        self::assertFalse($a->renew($claim));
        self::assertFalse($a->abandon($claim));
        self::assertFalse($a->markUnknown($claim));
        self::assertFalse($b->resolveCompleted($claim->attempt, 'overwrite'));
        self::assertFalse($b->resolveRetryable($claim->attempt));
    }

    public function testExecutorDoesNotInvokeCallbackOnReplay(): void
    {
        $request = Request::fromPayload('orders', 'id', 'body');
        $executions = 0;
        $callback = static function () use (&$executions): string {
            ++$executions;
            return '';
        };
        $first = new Executor($this->fixture->store(), $this->policy);
        $second = new Executor($this->fixture->store(), $this->policy);
        self::assertSame('', $first->execute($request, $callback));
        self::assertSame('', $second->execute($request, $callback));
        self::assertSame(1, $executions);
    }

    public function testExpiryNeverGrantsOwnershipAndOriginalOwnerCanComplete(): void
    {
        $a = $this->fixture->store();
        $request = Request::fromPayload('scope', 'expired', 'body');
        $claim = $a->acquire($request, $this->policy);
        self::assertInstanceOf(Claim::class, $claim);
        $this->fixture->advance(60);
        $b = $this->fixture->store();
        $unknown = $b->acquire($request, $this->policy);
        self::assertInstanceOf(Unknown::class, $unknown);
        self::assertSame($claim->attempt->id, $unknown->attempt->id);
        self::assertFalse($b->renew($claim));
        self::assertSame(0, $b->pruneExpired());
        self::assertInstanceOf(Unknown::class, $this->fixture->store()->inspect($request));
        self::assertTrue($a->complete($claim, 'late'));
        self::assertFalse($b->resolveRetryable($claim->attempt));
        $result = $b->inspect($request);
        self::assertInstanceOf(Completed::class, $result);
        self::assertSame('late', $result->payload);
        $this->fixture->advance(120);
        self::assertNull($a->inspect($request));
        $new = $b->acquire(Request::fromPayload('scope', 'expired', 'changed'), $this->policy);
        self::assertInstanceOf(Claim::class, $new);
        self::assertNotSame($claim->attempt->id, $new->attempt->id);
        self::assertFalse($a->complete($claim, 'old'));
    }

    public function testRecoveryAndOwnershipAreExact(): void
    {
        $a = $this->fixture->store();
        $b = $this->fixture->store();
        $request = Request::fromPayload('scope', 'recover', 'body');
        $claim = $a->acquire($request, $this->policy);
        self::assertInstanceOf(Claim::class, $claim);
        $forged = new Claim($claim->attempt, str_repeat('0', 64));
        self::assertFalse($b->markUnknown($forged));
        self::assertFalse($b->renew($forged));
        self::assertFalse($b->complete($forged, 'bad'));
        self::assertFalse($b->abandon($forged));
        self::assertFalse($b->resolveRetryable($claim->attempt));
        self::assertTrue($a->markUnknown($claim));
        self::assertTrue($a->markUnknown($claim));
        self::assertFalse($a->renew($claim));
        $different = new Attempt(Request::fromPayload('scope', 'recover', 'different'), $claim->attempt->id);
        self::assertFalse($b->resolveCompleted($different, 'bad'));
        self::assertTrue($b->resolveRetryable($claim->attempt));
        self::assertInstanceOf(Retryable::class, $a->inspect($request));
        self::assertSame(Conflict::FingerprintMismatch, $a->acquire($different->request, $this->policy));
        $next = $b->acquire($request, $this->policy);
        self::assertInstanceOf(Claim::class, $next);
        self::assertNotSame($claim->attempt->id, $next->attempt->id);
        self::assertNotSame($claim->token(), $next->token());
        self::assertFalse($a->abandon($claim));
        self::assertFalse($a->resolveRetryable($claim->attempt));
        self::assertTrue($b->markUnknown($next));
        self::assertTrue($a->resolveCompleted($next->attempt, "\0"));
        $result = $b->inspect($request);
        self::assertInstanceOf(Completed::class, $result);
        self::assertSame("\0", $result->payload);
        self::assertFalse($b->complete($next, 'stale'));
    }

    public function testRenewalUsesCapturedPolicyAndAbandonStartsRetention(): void
    {
        $store = $this->fixture->store();
        $request = Request::fromPayload('scope', 'renew', 'body');
        $claim = $store->acquire($request, $this->policy);
        self::assertInstanceOf(Claim::class, $claim);
        $before = $store->acquire($request, new Policy(1, 1));
        self::assertInstanceOf(InProgress::class, $before);
        $this->fixture->advance(30);
        self::assertTrue($store->renew($claim));
        $after = $store->inspect($request);
        self::assertInstanceOf(InProgress::class, $after);
        self::assertGreaterThanOrEqual($before->leaseUntil + 30, $after->leaseUntil);
        self::assertTrue($store->abandon($claim));
        $retryable = $store->inspect($request);
        self::assertInstanceOf(Retryable::class, $retryable);
        $this->fixture->advance(120);
        self::assertNull($store->inspect($request));
    }

    public function testDiscoveryAndPruneRespectBinaryCursorAndLimits(): void
    {
        $store = $this->fixture->store();
        $requests = [];
        foreach (["\xff", "a", "\0", "aa", "a\0"] as $scope) {
            $request = Request::fromPayload($scope, "\0", 'body');
            $requests[] = $request;
            $claim = $store->acquire($request, $this->policy);
            self::assertInstanceOf(Claim::class, $claim);
        }
        $terminal = $store->acquire(Request::fromPayload('terminal', '1', 'body'), $this->policy);
        $retryable = $store->acquire(Request::fromPayload('terminal', '2', 'body'), $this->policy);
        self::assertInstanceOf(Claim::class, $terminal);
        self::assertInstanceOf(Claim::class, $retryable);
        self::assertTrue($store->complete($terminal, 'value'));
        self::assertTrue($store->abandon($retryable));
        $this->fixture->advance(120);
        $page1 = $store->findUnknown(2);
        self::assertSame(["\0", 'a'], array_map(static fn (Attempt $a): string => $a->request->scope, $page1));
        $cursor = Request::fromPayload($page1[1]->request->scope, $page1[1]->request->key, 'ignored fingerprint');
        $page2 = $store->findUnknown(10, $cursor);
        self::assertSame(["a\0", 'aa', "\xff"], array_map(static fn (Attempt $a): string => $a->request->scope, $page2));
        self::assertSame([], $store->findUnknown(1, $page2[2]->request));
        self::assertSame(1, $store->pruneExpired(1));
        self::assertSame(1, $store->pruneExpired(10));
        self::assertSame(0, $store->pruneExpired(10));
        self::assertCount(5, $store->findUnknown());
        foreach ($requests as $request) {
            self::assertInstanceOf(Unknown::class, $store->inspect($request));
        }
    }

    public function testPayloadLimitFailureLeavesClaimUnsettled(): void
    {
        $store = $this->fixture->store(2);
        $request = Request::fromPayload('scope', 'limit', 'body');
        $claim = $store->acquire($request, $this->policy);
        self::assertInstanceOf(Claim::class, $claim);
        try {
            $store->complete($claim, 'abc');
            self::fail('Oversized payload was accepted.');
        } catch (StoreException) {
            self::assertInstanceOf(InProgress::class, $store->inspect($request));
        }
        self::assertTrue($store->complete($claim, "a\0"));
        $result = $store->inspect($request);
        self::assertInstanceOf(Completed::class, $result);
        self::assertSame("a\0", $result->payload);
    }

    public function testOverflowRollsBackWithoutAcquiring(): void
    {
        $store = $this->fixture->store();
        $request = Request::fromPayload('scope', 'overflow', 'body');
        try {
            $store->acquire($request, new Policy(PHP_INT_MAX, 1));
            self::fail('Overflowing deadline was accepted.');
        } catch (StoreException) {
            self::assertNull($store->inspect($request));
        }
        self::assertInstanceOf(Claim::class, $store->acquire($request, $this->policy));
    }

    public function testUnrepresentableRetentionRejectsNewAttemptsWithoutAffectingRetainedResults(): void
    {
        $this->fixture->advance(86400);
        $store = $this->fixture->store();
        $request = Request::fromPayload('scope', 'retention-overflow', 'body');
        $conflict = Request::fromPayload('scope', 'retention-overflow', 'different');
        $bad = new Policy(10, PHP_INT_MAX);
        $good = new Policy(10, 10);
        $calls = 0;
        $executor = new Executor($store, $bad);
        try {
            $executor->execute($request, static function () use (&$calls): string {
                ++$calls;
                return 'effect';
            });
            self::fail('Unrepresentable retention was accepted.');
        } catch (StoreException $e) {
            self::assertStringContainsString('Timestamp overflow', $e->getMessage());
        }
        self::assertSame(0, $calls);
        self::assertNull($store->inspect($request));
        $claim = $store->acquire($request, $good);
        self::assertInstanceOf(Claim::class, $claim);
        self::assertInstanceOf(InProgress::class, $store->acquire($request, $bad));
        self::assertSame(Conflict::FingerprintMismatch, $store->acquire($conflict, $bad));
        self::assertTrue($store->markUnknown($claim));
        $unknown = $store->acquire($request, $bad);
        self::assertInstanceOf(Unknown::class, $unknown);
        self::assertEquals($claim->attempt, $unknown->attempt);
        self::assertTrue($store->resolveRetryable($claim->attempt));
        $retryable = $store->inspect($request);
        self::assertInstanceOf(Retryable::class, $retryable);
        try {
            $store->acquire($request, $bad);
            self::fail('Unrepresentable retry policy was accepted.');
        } catch (StoreException $e) {
            self::assertStringContainsString('Timestamp overflow', $e->getMessage());
        }
        self::assertEquals($retryable, $store->inspect($request));
        $next = $store->acquire($request, $good);
        self::assertInstanceOf(Claim::class, $next);
        self::assertNotSame($claim->attempt->id, $next->attempt->id);
        self::assertFalse($store->complete($claim, 'stale'));
        self::assertTrue($store->complete($next, 'saved'));
        $completed = $store->acquire($request, $bad);
        self::assertInstanceOf(Completed::class, $completed);
        self::assertSame('saved', $completed->payload);
        $this->fixture->advance(10);
        try {
            $store->acquire($conflict, $bad);
            self::fail('Unrepresentable replacement policy was accepted.');
        } catch (StoreException $e) {
            self::assertStringContainsString('Timestamp overflow', $e->getMessage());
        }
        self::assertNull($store->inspect($request));
        self::assertInstanceOf(Claim::class, $store->acquire($conflict, $good));
    }

    public function testExactLeaseAndRetentionBoundariesUnderFrozenDatabaseClock(): void
    {
        $this->fixture->advance(86400);
        $store = $this->fixture->store();
        $request = Request::fromPayload('scope', 'exact-boundary', 'body');
        $claim = $store->acquire($request, new Policy(2, 2));
        self::assertInstanceOf(Claim::class, $claim);
        $active = $store->inspect($request);
        self::assertInstanceOf(InProgress::class, $active);
        $this->fixture->advance(1);
        self::assertEquals($active, $store->inspect($request));
        $this->fixture->advance(1);
        self::assertInstanceOf(Unknown::class, $store->inspect($request));
        self::assertFalse($store->renew($claim));
        self::assertTrue($store->complete($claim, 'settled'));
        $result = $store->inspect($request);
        self::assertInstanceOf(Completed::class, $result);
        self::assertSame($active->leaseUntil + 2, $result->expiresAt);
        $this->fixture->advance(1);
        self::assertEquals($result, $store->inspect($request));
        self::assertSame(0, $store->pruneExpired());
        $this->fixture->advance(1);
        self::assertNull($store->inspect($request));
        self::assertSame(1, $store->pruneExpired());
        self::assertInstanceOf(Claim::class, $store->acquire($request, $this->policy));
    }

    public function testLateRetentionOverflowCanSettleAndRenewalStillFailsClosed(): void
    {
        $clock = $this->fixture->table('idempotency_clock');
        $this->fixture->driver()->execute("UPDATE $clock SET observed = :instant", ['instant' => PHP_INT_MAX - 100]);
        $store = $this->fixture->store();
        $claims = [];
        foreach (['complete', 'abandon', 'recover-complete', 'recover-retry'] as $key) {
            $claim = $store->acquire(Request::fromPayload('overflow', $key, 'input'), new Policy(80, 100));
            self::assertInstanceOf(Claim::class, $claim);
            $claims[] = $claim;
        }
        $this->fixture->advance(30);
        $before = $store->inspect($claims[0]->attempt->request);
        self::assertInstanceOf(InProgress::class, $before);
        self::assertSame(PHP_INT_MAX - 20, $before->leaseUntil);
        try {
            $store->renew($claims[0]);
            self::fail('An overflowing lease renewal was accepted.');
        } catch (StoreException $e) {
            self::assertStringContainsString('Timestamp overflow', $e->getMessage());
        }
        self::assertEquals($before, $store->inspect($claims[0]->attempt->request));
        self::assertTrue($store->complete($claims[0], 'completed'));
        self::assertTrue($store->abandon($claims[1]));
        self::assertTrue($store->markUnknown($claims[2]));
        self::assertTrue($store->markUnknown($claims[3]));
        self::assertTrue($store->resolveCompleted($claims[2]->attempt, 'recovered'));
        self::assertTrue($store->resolveRetryable($claims[3]->attempt));
        $fresh = $this->fixture->store();
        foreach ($claims as $i => $claim) {
            $result = $fresh->inspect($claim->attempt->request);
            self::assertInstanceOf($i % 2 === 0 ? Completed::class : Retryable::class, $result);
            self::assertSame(RetentionDeadline::NEVER, $result->expiresAt);
            self::assertFalse($fresh->complete($claim, 'stale'));
        }
        $next = $fresh->acquire($claims[1]->attempt->request, new Policy(1, 1));
        self::assertInstanceOf(Claim::class, $next);
        self::assertNotSame($claims[1]->attempt->id, $next->attempt->id);
        self::assertTrue($fresh->complete($next, 'retried'));
        $this->fixture->advance(70);
        self::assertSame(1, $store->pruneExpired());
        self::assertSame('completed', $fresh->inspect($claims[0]->attempt->request)->payload);
        self::assertSame('recovered', $fresh->inspect($claims[2]->attempt->request)->payload);
        self::assertInstanceOf(Retryable::class, $fresh->inspect($claims[3]->attempt->request));
        self::assertSame([], $fresh->findUnknown());
    }

    public function testFullLengthBinaryIdentityAndPrefixDoNotAlias(): void
    {
        $store = $this->fixture->store();
        $scope = str_repeat("\xff", 254) . "\0";
        $key = str_repeat("\0", 254) . "\xff";
        $first = Request::fromPayload($scope, $key, 'input');
        $second = Request::fromPayload($scope, substr($key, 0, -1), 'input');
        $a = $store->acquire($first, $this->policy);
        $b = $store->acquire($second, $this->policy);
        self::assertInstanceOf(Claim::class, $a);
        self::assertInstanceOf(Claim::class, $b);
        self::assertTrue($store->complete($a, 'full-length'));
        self::assertTrue($store->complete($b, 'prefix'));
        $result = $store->inspect($first);
        self::assertInstanceOf(Completed::class, $result);
        self::assertSame('full-length', $result->payload);
        $result = $store->inspect($second);
        self::assertInstanceOf(Completed::class, $result);
        self::assertSame('prefix', $result->payload);
    }

    public function testExistingTransactionIsNotCommittedOrRolledBackByStore(): void
    {
        $db = $this->fixture->connection();
        $driver = $db->getDriver(DatabaseInterface::WRITE);
        $store = new PostgresStore($db, $this->fixture->schema);
        $request = Request::fromPayload('scope', 'transaction', 'body');
        self::assertTrue($driver->beginTransaction());
        try {
            $store->acquire($request, $this->policy);
            self::fail('Nested transaction was accepted.');
        } catch (StoreException) {
            self::assertSame(1, $driver->getTransactionLevel());
        } finally {
            $driver->rollbackTransaction();
        }
        self::assertNull($store->inspect($request));
        self::assertInstanceOf(Claim::class, $store->acquire($request, $this->policy));
    }

    public function testCallerOwnedRawSqlTransactionIsNotAdoptedOrDisconnected(): void
    {
        $database = $this->fixture->connection();
        $driver = $database->getDriver(DatabaseInterface::WRITE);
        $observer = $this->fixture->driver();
        $table = $this->fixture->table('caller_transaction_probe');
        $observer->execute("CREATE TABLE $table (id integer PRIMARY KEY)");
        $count = static function (\Cycle\Database\Driver\DriverInterface $connection) use ($table): int {
            $statement = $connection->query("SELECT count(*) FROM $table");
            try {
                return (int) $statement->fetchColumn();
            } finally {
                $statement->close();
            }
        };
        $store = new PostgresStore($database, $this->fixture->schema);
        $request = Request::fromPayload('scope', 'raw-transaction', 'body');
        $calls = 0;
        // SQL-issued BEGIN is not reflected in Cycle's nesting counter.
        $driver->execute('BEGIN');
        $committed = false;
        try {
            self::assertSame(0, $driver->getTransactionLevel());
            self::assertSame(1, $driver->execute("INSERT INTO $table (id) VALUES (1)"));
            self::assertSame(0, $count($observer));
            try {
                (new Executor($store, $this->policy))->execute($request, static function () use (&$calls): string {
                    ++$calls;
                    return 'must not run';
                });
                self::fail('Caller-owned SQL transaction was adopted.');
            } catch (StoreException) {
                self::assertSame(0, $calls);
                self::assertTrue($driver->isConnected());
                self::assertSame(0, $driver->getTransactionLevel());
                self::assertSame(1, $count($driver));
                self::assertSame(0, $count($observer));
            }
            $driver->execute('COMMIT');
            $committed = true;
        } finally {
            if (!$committed) {
                $driver->execute('ROLLBACK');
            }
        }
        self::assertSame(1, $count($observer));
        $fresh = $this->fixture->store();
        self::assertNull($fresh->inspect($request));
        self::assertInstanceOf(Claim::class, $fresh->acquire($request, $this->policy));
        $this->expectException(StoreException::class);
        $this->expectExceptionMessage('Discard this physical write driver');
        $store->inspect($request);
    }

    public function testInstallationDoesNotReplaceExistingData(): void
    {
        $store = $this->fixture->store();
        $request = Request::fromPayload('scope', 'install', 'body');
        $claim = $store->acquire($request, $this->policy);
        self::assertInstanceOf(Claim::class, $claim);
        try {
            Schema::install($this->fixture->connection(), $this->fixture->schema);
            self::fail('Installation unexpectedly replaced the schema.');
        } catch (StoreException) {
            self::assertInstanceOf(InProgress::class, $store->inspect($request));
        }
    }

    public function testInvalidStoredRetentionFailsClosedWithoutSettlingOrReacquiring(): void
    {
        $this->fixture->advance(86400);
        $store = $this->fixture->store();
        $request = Request::fromPayload('corrupt-record', 'policy', 'input');
        $claim = $store->acquire($request, new Policy(60, 120));
        self::assertInstanceOf(Claim::class, $claim);

        // Deliberately break a CHECK in the isolated fixture. Such schema
        // changes are unsupported, but an invalid policy must fail closed
        // rather than complete with an immediately expired result.
        $table = $this->fixture->table();
        $this->fixture->driver()->execute("ALTER TABLE $table DROP CONSTRAINT idempotency_records_retention_seconds_check");
        self::assertSame(1, $this->fixture->driver()->execute("UPDATE $table SET retention_seconds = 0"));
        $calls = 0;
        foreach ([
            static fn () => $store->complete($claim, 'result'),
            static fn () => $store->abandon($claim),
            static fn () => $store->inspect($request),
            static function () use ($store, $request, &$calls): string {
                return (new Executor($store, new Policy(60, 120)))->execute(
                    $request,
                    static function () use (&$calls): string {
                        ++$calls;
                        return 'must not run';
                    },
                );
            },
        ] as $operation) {
            try {
                $operation();
                self::fail('Corrupt stored retention was accepted.');
            } catch (StoreException $error) {
                self::assertStringContainsString('Invalid stored idempotency policy', $error->getMessage());
            }
        }
        self::assertSame(0, $calls);
        self::assertSame(1, $this->fixture->driver()->execute("UPDATE $table SET retention_seconds = 120"));
        self::assertInstanceOf(InProgress::class, $store->inspect($request));
        self::assertTrue($store->complete($claim, 'verified'));
        $result = $store->inspect($request);
        self::assertInstanceOf(Completed::class, $result);
        self::assertSame('verified', $result->payload);
    }

    public function testClockPersistsTheAuthoritativeSampleBeforeReturningClaim(): void
    {
        $clock = $this->fixture->table('idempotency_clock');
        // A fresh test schema has no attempts. Force a known older clock value
        // so acquisition must update it regardless of runner timing.
        self::assertSame(1, $this->fixture->driver()->execute("UPDATE $clock SET observed = 1"));
        $store = $this->fixture->store();
        $request = Request::fromPayload('clock', 'persist-sample', 'input');
        $claim = $store->acquire($request, new Policy(60, 120));
        self::assertInstanceOf(Claim::class, $claim);

        $statement = $this->fixture->driver()->query("SELECT observed FROM $clock");
        try {
            $observed = (int) $statement->fetchColumn();
        } finally {
            $statement->close();
        }
        self::assertGreaterThan(1, $observed);
        // A separate physical connection observes the committed claim, using
        // the deadline calculated from the exact persisted acquisition sample.
        $state = $this->fixture->store()->inspect($request);
        self::assertInstanceOf(InProgress::class, $state);
        self::assertSame($observed + 60, $state->leaseUntil);
    }

    public function testClockDoesNotRewriteItsTupleWhenTimeHasNotAdvanced(): void
    {
        $this->fixture->advance(3600);
        $clock = $this->fixture->table('idempotency_clock');
        $read = function () use ($clock): array {
            $statement = $this->fixture->driver()->query("SELECT observed, xmin::text AS version FROM $clock");
            try {
                $row = $statement->fetch();
                self::assertIsArray($row);
                return $row;
            } finally {
                $statement->close();
            }
        };
        $before = $read();
        $store = $this->fixture->store();
        $request = Request::fromPayload('clock', 'stable-second', 'body');
        self::assertInstanceOf(Claim::class, $store->acquire($request, $this->policy));
        self::assertInstanceOf(InProgress::class, $store->inspect($request));
        self::assertSame($before, $read());
    }

    public function testUnchangedRenewalAndRepeatedUnknownDoNotRewriteRecord(): void
    {
        $this->fixture->advance(86400);
        $store = $this->fixture->store();
        $request = Request::fromPayload('scope', 'unchanged-transition', 'body');
        $claim = $store->acquire($request, new Policy(60, 120));
        self::assertInstanceOf(Claim::class, $claim);

        $table = $this->fixture->table();
        $read = function () use ($table): array {
            $statement = $this->fixture->driver()->query(
                "SELECT state, deadline, xmin::text AS version FROM $table",
            );
            try {
                $row = $statement->fetch();
                self::assertIsArray($row);
                return $row;
            } finally {
                $statement->close();
            }
        };

        $initial = $read();
        self::assertSame('active', $initial['state']);
        self::assertTrue($store->renew($claim));
        self::assertSame($initial, $read(), 'Renewal within the same logical second must not rewrite the row.');

        $this->fixture->advance(1);
        self::assertTrue($store->renew($claim));
        $renewed = $read();
        self::assertSame('active', $renewed['state']);
        self::assertSame((int) $initial['deadline'] + 1, (int) $renewed['deadline']);
        self::assertNotSame($initial['version'], $renewed['version']);

        self::assertTrue($store->markUnknown($claim));
        $unknown = $read();
        self::assertSame('unknown', $unknown['state']);
        self::assertSame($renewed['deadline'], $unknown['deadline']);
        self::assertNotSame($renewed['version'], $unknown['version']);
        self::assertTrue($store->markUnknown($claim));
        self::assertSame($unknown, $read(), 'Repeated uncertainty must not rewrite the row.');

        $token = $claim->token();
        $forged = new Claim($claim->attempt, ($token[0] === '0' ? '1' : '0') . substr($token, 1));
        self::assertFalse($store->markUnknown($forged));
        self::assertFalse($store->renew($claim));
        self::assertSame($unknown, $read());
        $status = $store->inspect($request);
        self::assertInstanceOf(Unknown::class, $status);
        self::assertSame($claim->attempt->id, $status->attempt->id);
        self::assertTrue($store->complete($claim, 'verified'));
        $result = $store->inspect($request);
        self::assertInstanceOf(Completed::class, $result);
        self::assertSame('verified', $result->payload);
    }

    public function testMarkUnknownMaterializesExpiredActiveRecord(): void
    {
        $this->fixture->advance(86400);
        $store = $this->fixture->store();
        $request = Request::fromPayload('scope', 'materialized-unknown', 'body');
        $claim = $store->acquire($request, new Policy(1, 120));
        self::assertInstanceOf(Claim::class, $claim);
        $this->fixture->advance(1);
        self::assertInstanceOf(Unknown::class, $store->inspect($request));
        self::assertTrue($store->markUnknown($claim));
        $statement = $this->fixture->driver()->query('SELECT state FROM ' . $this->fixture->table());
        try {
            self::assertSame('unknown', $statement->fetchColumn());
        } finally {
            $statement->close();
        }
        self::assertFalse($store->renew($claim));
        self::assertTrue($store->complete($claim, 'late'));
    }

    public function testUnloggedRecordsFailClosed(): void
    {
        $table = $this->fixture->table();
        $this->fixture->driver()->execute("ALTER TABLE $table SET UNLOGGED");
        $store = $this->fixture->store();
        $request = Request::fromPayload('durability', 'unlogged-records', 'body');
        $this->expectException(StoreException::class);
        $store->acquire($request, $this->policy);
    }

    public function testUnloggedClockFailsClosed(): void
    {
        $table = $this->fixture->table('idempotency_clock');
        $this->fixture->driver()->execute("ALTER TABLE $table SET UNLOGGED");
        $store = $this->fixture->store();
        $request = Request::fromPayload('durability', 'unlogged-clock', 'body');
        $this->expectException(StoreException::class);
        $store->acquire($request, $this->policy);
    }

    public function testSystemSchemasAreRejectedBeforeInstallation(): void
    {
        foreach (['pg_temp', 'pg_temp_123', 'pg_catalog', 'information_schema'] as $schema) {
            try {
                Schema::install($this->fixture->connection(), $schema);
                self::fail('A system schema was accepted.');
            } catch (\InvalidArgumentException $e) {
                self::assertStringContainsString('non-system', $e->getMessage());
            }
        }
    }

    public function testExistingReplaySurvivesReducedWritePayloadLimit(): void
    {
        $request = Request::fromPayload('scope', 'replay-with-new-limit', 'body');
        $original = $this->fixture->store();
        $claim = $original->acquire($request, $this->policy);
        self::assertInstanceOf(Claim::class, $claim);
        $payload = random_bytes(131072);
        self::assertTrue($original->complete($claim, $payload));
        $small = $this->fixture->store(0);
        self::assertSame(Conflict::FingerprintMismatch, $small->acquire(
            Request::fromPayload($request->scope, $request->key, 'different'), $this->policy));
        self::assertFalse($small->complete($claim, 'forbidden'));
        $result = $small->acquire($request, $this->policy);
        self::assertInstanceOf(Completed::class, $result);
        self::assertSame($payload, $result->payload);
        $this->fixture->advance(120);
        self::assertNull($small->inspect($request));
    }

    public function testSensitiveCallbacksAreRedactedInExceptionTraces(): void
    {
        $store = $this->fixture->store(0);
        $request = Request::fromPayload('scope', 'redaction', 'body');
        $claim = $store->acquire($request, $this->policy);
        self::assertInstanceOf(Claim::class, $claim);
        $previous = ini_get('zend.exception_ignore_args');
        self::assertNotFalse(ini_set('zend.exception_ignore_args', '0'));
        try {
            $store->complete($claim, 'private result');
            self::fail('Oversized payload was accepted.');
        } catch (StoreException $e) {
            $checked = [];
            foreach ($e->getTrace() as $frame) {
                $method = $frame['function'] ?? null;
                if ($method === 'transaction' || $method === 'ownerMutation') {
                    $args = $frame['args'] ?? [];
                    self::assertNotEmpty($args);
                    foreach ($args as $argument) {
                        self::assertInstanceOf(\SensitiveParameterValue::class, $argument);
                    }
                    $checked[] = $method;
                }
            }
            self::assertContains('transaction', $checked);
            self::assertContains('ownerMutation', $checked);
        } finally {
            ini_set('zend.exception_ignore_args', (string) $previous);
        }
        self::assertInstanceOf(InProgress::class, $store->inspect($request));
    }

    public function testConcurrentProcessesGrantOnlyOneClaimAndRetainItAfterExit(): void
    {
        $processes = [];
        $holder = $this->fixture->connection()->getDriver(DatabaseInterface::WRITE);
        self::assertTrue($holder->beginTransaction());
        $held = true;
        try {
            $holder->execute('UPDATE ' . $this->fixture->table('idempotency_clock') . ' SET observed = observed');
            $pids = [];
            for ($i = 0; $i < 2; ++$i) {
                $process = new Process([PHP_BINARY, __DIR__ . '/worker.php', $this->fixture->schema]);
                $processes[] = $process;
                $line = $process->readLine();
                self::assertMatchesRegularExpression('/\A[1-9][0-9]*\n\z/', $line);
                $pids[] = (int) trim($line);
            }
            self::assertNotSame($pids[0], $pids[1]);
            foreach ($processes as $process) {
                $process->send("go\n");
            }
            // Verify actual overlapping contention, rather than relying on process launch timing.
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
            self::assertSame(2, $blocked, 'Both workers must reach the database lock barrier.');
            self::assertTrue($holder->rollbackTransaction());
            $held = false;
            $results = [];
            foreach ($processes as $index => $process) {
                $results[] = trim($process->readLine());
                $process->waitForSuccess();
                $process->close();
                unset($processes[$index]);
            }
            sort($results);
            self::assertSame(['claim', 'in-progress'], $results);
        } finally {
            if ($held) {
                $holder->rollbackTransaction();
            }
            foreach ($processes as $process) {
                $process->close();
            }
        }
        $request = Request::fromPayload('concurrency', 'same-key', 'same-body');
        $this->fixture->advance(60);
        $unknown = $this->fixture->store()->acquire($request, $this->policy);
        self::assertInstanceOf(Unknown::class, $unknown);
        self::assertTrue($this->fixture->store()->resolveCompleted($unknown->attempt, 'verified'));
        $result = $this->fixture->store()->inspect($request);
        self::assertInstanceOf(Completed::class, $result);
        self::assertSame('verified', $result->payload);
    }
}
