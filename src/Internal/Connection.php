<?php
declare(strict_types=1);

namespace Componenta\Idempotency\Cycle\Internal;

use Componenta\Idempotency\{Request, StoreException};
use Componenta\Idempotency\Cycle\ConcurrencyMode;
use Cycle\Database\DatabaseInterface;
use Cycle\Database\Driver\DriverInterface;
use Cycle\Database\Exception\DBALException;
use Cycle\Database\Injection\ParameterInterface;

/** @internal */
final class Connection
{
    private readonly DriverInterface $driver;
    /** @var \WeakMap<DriverInterface, true>|null */
    private static ?\WeakMap $unusableDrivers = null;

    /** @var \WeakMap<DriverInterface, true>|null */
    private static ?\WeakMap $activeDrivers = null;

    public function __construct(
        #[\SensitiveParameter] DatabaseInterface $database,
        private readonly string $schema,
        private readonly int $timeoutMilliseconds,
        private readonly ConcurrencyMode $concurrencyMode = ConcurrencyMode::PerKey,
    ) {
        if (preg_match('/\A[a-z_][a-z0-9_]{0,62}\z/', $schema) !== 1
            || str_starts_with($schema, 'pg_') || $schema === 'information_schema') {
            throw new \InvalidArgumentException('Use an explicit non-system lowercase ASCII PostgreSQL schema name.');
        }
        if ($timeoutMilliseconds < 1 || $timeoutMilliseconds > 2147483647) {
            throw new \InvalidArgumentException('Invalid PostgreSQL timeout.');
        }
        try {
            $this->driver = $database->getDriver(DatabaseInterface::WRITE);
            if ($this->driver->getType() !== 'Postgres' || $this->driver->isReadonly()) {
                throw new StoreException('A writable PostgreSQL driver is required.');
            }
        } catch (\Throwable $e) {
            throw new StoreException('Cannot initialize PostgreSQL idempotency connection.', 0, self::safeFailure($e));
        }
    }

    /** @template T
     * @param callable(): T $operation
     * @return T
     */
    public function transaction(#[\SensitiveParameter] callable $operation, #[\SensitiveParameter] ?Request $lockKey = null): mixed
    {
        $unusable = self::$unusableDrivers ??= self::newDriverMap();
        $active = self::$activeDrivers ??= self::newDriverMap();
        if (isset($unusable[$this->driver])) {
            throw new StoreException('Discard this physical write driver after an unconfirmed transaction outcome.');
        }
        if (isset($active[$this->driver])) {
            throw new StoreException('A concurrent or reentrant operation on the same write driver is not supported.');
        }
        $active[$this->driver] = true;
        $beginAttempted = false;
        $owned = false;
        $boundaryInvalid = false;
        $commitAttempted = false;
        try {
            if ($this->transactionLevel() !== 0) {
                throw new StoreException('Idempotency operations require an independent write transaction.');
            }
            $beginAttempted = true;
            if (!$this->driver->beginTransaction() || $this->transactionLevel() !== 1) {
                throw new StoreException('The driver did not confirm transaction start.');
            }
            $owned = true;
            if ($this->driver instanceof DedicatedPostgresDriver) {
                $this->driver->initializeStoreTransaction($this->timeoutMilliseconds);
            } else {
                $this->execute('SET TRANSACTION ISOLATION LEVEL READ COMMITTED, READ WRITE');
                // Install independent transaction-local settings in one round trip.
                // Qualify set_config: the connection's prior search path is not yet trusted.
                // The timeout cannot bound this setup statement itself; set it before
                // assigning the transaction ID and inspecting the server.
                $timeout = $this->timeoutMilliseconds . 'ms';
                $this->execute("SELECT pg_catalog.set_config('search_path', 'pg_catalog, pg_temp', true),
                    pg_catalog.set_config('row_security', 'off', true),
                    pg_catalog.set_config('statement_timeout', :statement_timeout, true),
                    pg_catalog.set_config('lock_timeout', :lock_timeout, true)",
                    ['statement_timeout' => $timeout, 'lock_timeout' => $timeout]);
            }
            // Acquire the identity lock before any clock-row or storage-table
            // locks. A waiter for a hot key must not block unrelated maintenance
            // or clock advancement. Local statement/lock timeouts are in force.
            $prefix = '';
            $projection = '';
            $parameters = [];
            if ($lockKey !== null) {
                $prefix = "WITH keyed AS MATERIALIZED (
                    SELECT pg_catalog.pg_advisory_xact_lock(
                        pg_catalog.hashtextextended(CAST(:identity AS text) COLLATE \"C\", 0)) AS held
                ) ";
                $projection = ', (SELECT count(*) FROM keyed) AS key_locked';
                $parameters['identity'] = $this->lockIdentity($lockKey);
            }
            $context = $this->one($prefix . "SELECT set_config('synchronous_commit', CASE WHEN current_setting('synchronous_commit') = 'remote_apply'
                    THEN 'remote_apply' ELSE 'on' END, true) AS commit_mode,
                pg_current_xact_id()::text AS xid, pg_backend_pid() AS pid,
                current_setting('server_version_num') AS version,
                current_setting('fsync') AS fsync, current_setting('full_page_writes') AS full_page_writes" . $projection, $parameters);
            if ($lockKey !== null && self::integer($context['key_locked'] ?? null) !== 1) {
                throw new StoreException('Cannot establish the idempotency key lock.');
            }
            $xid = self::string($context['xid'] ?? null);
            $pid = self::integer($context['pid'] ?? null);
            if (self::integer($context['version'] ?? null) < 160000) {
                throw new StoreException('PostgreSQL 16 or newer is required.');
            }
            if (($context['fsync'] ?? null) !== 'on' || ($context['full_page_writes'] ?? null) !== 'on') {
                throw new StoreException('Durable idempotency requires PostgreSQL fsync=on and full_page_writes=on.');
            }
            if (!in_array($context['commit_mode'] ?? null, ['on', 'remote_apply'], true)) {
                throw new StoreException('PostgreSQL did not confirm a durable synchronous commit mode.');
            }
            $result = $operation();
            if ($this->transactionLevel() !== 1) {
                // A missing or nested transaction can no longer be resolved safely here.
                $boundaryInvalid = true;
                throw new StoreException('The idempotency transaction boundary changed.');
            }
            $commitAttempted = true;
            if (!$this->driver->commitTransaction() || $this->transactionLevel() !== 0) {
                throw new StoreException('The driver did not confirm commit.');
            }
            // A Cycle driver can report true when its PDO transaction is already absent.
            // Verify the exact top-level transaction on the same backend before releasing a claim.
            $confirmation = $this->one("SELECT pg_catalog.pg_xact_status(CAST(:xid AS pg_catalog.xid8)) AS status,
                pg_catalog.pg_backend_pid() AS pid", ['xid' => $xid]);
            if (($confirmation['status'] ?? null) !== 'committed' || self::integer($confirmation['pid'] ?? null) !== $pid) {
                throw new StoreException('PostgreSQL did not confirm the original transaction commit.');
            }
            return $result;
        } catch (\Throwable $e) {
            $e = self::safeFailure($e);
            if ($commitAttempted || $boundaryInvalid || ($beginAttempted && !$owned)) {
                throw $this->quarantine($unusable, $owned,
                    'Transaction outcome unconfirmed; discard the connection and inspect authoritative state.', $e);
            }
            if ($owned) {
                try {
                    if ($this->transactionLevel() !== 1
                        || !$this->driver->rollbackTransaction() || $this->transactionLevel() !== 0) {
                        throw new StoreException('The driver did not confirm rollback.');
                    }
                } catch (\Throwable $rollback) {
                    throw $this->quarantine($unusable, $owned,
                        'Rollback unconfirmed; discard the connection and inspect authoritative state.', $e, self::safeFailure($rollback));
                }
            }
            throw $e instanceof StoreException ? $e : new StoreException('PostgreSQL idempotency operation failed.', 0, $e);
        } finally {
            unset($active[$this->driver]);
        }
    }

    /**
     * Cycle may retain interpolated SQL and PDO's message may include row data.
     * Preserve the safe SQLSTATE, not the database exception or its raw trace.
     */
    private static function safeFailure(#[\SensitiveParameter] \Throwable $failure): \Throwable
    {
        $databaseFailure = false;
        $sqlState = null;
        for ($cause = $failure; $cause !== null; $cause = $cause->getPrevious()) {
            if ($cause instanceof DBALException) {
                $databaseFailure = true;
            }
            if ($cause instanceof \PDOException) {
                $databaseFailure = true;
                $candidate = $cause->errorInfo[0] ?? $cause->getCode();
                if (is_string($candidate) && preg_match('/\A[0-9A-Z]{5}\z/', $candidate) === 1) {
                    $sqlState = $candidate;
                }
            }
        }
        if (!$databaseFailure) {
            return $failure;
        }
        return new StoreException('PostgreSQL driver failure' . ($sqlState === null ? '.' : ' (SQLSTATE ' . $sqlState . ').'));
    }

    /** @return \WeakMap<DriverInterface, true> */
    private static function newDriverMap(): \WeakMap
    {
        /** @var \WeakMap<DriverInterface, true> $map */
        $map = new \WeakMap();
        return $map;
    }

    /** Read mutable driver state again after every transaction boundary.
     * @phpstan-impure
     */
    private function transactionLevel(): int
    {
        return $this->driver->getTransactionLevel();
    }

    /** @param \WeakMap<DriverInterface, true> $unusable */
    private function quarantine(
        #[\SensitiveParameter] \WeakMap $unusable,
        bool $owned,
        string $message,
        #[\SensitiveParameter] \Throwable $failure,
        #[\SensitiveParameter] ?\Throwable $rollbackFailure = null,
    ): StoreException {
        $unusable[$this->driver] = true;
        $disconnectFailure = null;
        // A failed commit/rollback can leave the transaction and the global
        // clock lock alive. Release the owned session instead of relying on
        // the application to eventually destroy the poisoned driver.
        // Never disconnect a session if BEGIN did not establish ownership.
        if ($owned) {
            try {
                $this->driver->disconnect();
                if ($this->driver->isConnected() || $this->transactionLevel() !== 0) {
                    throw new StoreException('The quarantined driver did not confirm disconnection.');
                }
            } catch (\Throwable $error) {
                $disconnectFailure = self::safeFailure($error);
            }
        }
        return new TransactionFailure($message, $failure, $rollbackFailure, $disconnectFailure);
    }

    /** @return array{schema:string,timeoutMilliseconds:int} */
    public function __debugInfo(): array
    {
        return ['schema' => $this->schema, 'timeoutMilliseconds' => $this->timeoutMilliseconds];
    }

    public function table(string $name): string
    {
        return '"' . $this->schema . '"."' . $name . '"';
    }

    /** @param non-empty-string $sql
     * @param array<string, int|string|null> $parameters
     * @return array<string, mixed>|null
     */
    public function one(string $sql, #[\SensitiveParameter] array $parameters = []): ?array
    {
        $statement = $this->driver->query($sql, $parameters);
        try {
            $row = $statement->fetch();
            $result = $row === false ? null : self::associativeRow($row);
        } catch (\Throwable $failure) {
            self::closeAfterReadFailure($statement->close(...), $failure);
        }
        $statement->close();
        return $result;
    }

    /** @param non-empty-string $sql
     * @param array<string, int|string|null> $parameters
     * @return list<array<string, mixed>>
     */
    public function all(string $sql, #[\SensitiveParameter] array $parameters = []): array
    {
        $statement = $this->driver->query($sql, $parameters);
        try {
            $rows = [];
            foreach ($statement->fetchAll() as $row) {
                $rows[] = self::associativeRow($row);
            }
        } catch (\Throwable $failure) {
            self::closeAfterReadFailure($statement->close(...), $failure);
        }
        $statement->close();
        return $rows;
    }

    /** @param \Closure(): void $close */
    private static function closeAfterReadFailure(
        #[\SensitiveParameter] \Closure $close,
        #[\SensitiveParameter] \Throwable $failure,
    ): never {
        try {
            $close();
        } catch (\Throwable $closeFailure) {
            throw new CursorFailure(self::safeFailure($failure), self::safeFailure($closeFailure));
        }
        throw $failure;
    }

    /** The dedicated factory guarantees native PDO prepares for bytea binding. */
    public function supportsNativePayload(): bool
    {
        return $this->driver instanceof DedicatedPostgresDriver;
    }

    /** @param non-empty-string $sql
     * @param array<string, int|string|null|ParameterInterface> $parameters */
    public function execute(string $sql, #[\SensitiveParameter] array $parameters = []): int
    {
        return $this->driver->execute($sql, $parameters);
    }

    private function guardTables(): void
    {
        $table = $this->table('idempotency_clock');
        $records = $this->table('idempotency_records');
        // Lock the physical tables, not any descendants. Inheritance is unsupported:
        // a parent's primary key does not constrain inherited rows.
        $this->execute("LOCK TABLE ONLY $table, ONLY $records IN ROW EXCLUSIVE MODE");
        $relations = $this->one("SELECT count(*) AS total FROM pg_catalog.pg_class AS r
            WHERE r.oid IN (CAST(:clock AS pg_catalog.regclass), CAST(:records AS pg_catalog.regclass))
                AND r.relkind = 'r' AND r.relpersistence = 'p'
                AND EXISTS (
                    SELECT 1 FROM pg_catalog.pg_index AS k
                    WHERE k.indrelid = r.oid AND k.indisprimary AND k.indisunique
                        AND k.indisvalid AND k.indisready AND k.indislive AND k.indimmediate
                        AND k.indnkeyatts = CASE WHEN r.relname = 'idempotency_clock' THEN 1 ELSE 2 END
                        AND k.indkey[0] = (SELECT a.attnum FROM pg_catalog.pg_attribute AS a
                            WHERE a.attrelid = r.oid AND NOT a.attisdropped
                                AND a.attname = CASE WHEN r.relname = 'idempotency_clock' THEN 'singleton' ELSE 'scope' END)
                        AND (r.relname = 'idempotency_clock' OR k.indkey[1] = (
                            SELECT a.attnum FROM pg_catalog.pg_attribute AS a
                            WHERE a.attrelid = r.oid AND NOT a.attisdropped AND a.attname = 'operation_key'))
                )
                AND NOT r.relrowsecurity AND NOT r.relforcerowsecurity
                AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_policy AS p WHERE p.polrelid = r.oid)
                AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_inherits AS i WHERE i.inhrelid = r.oid)
                AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_inherits AS i WHERE i.inhparent = r.oid)
                AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_trigger AS t WHERE t.tgrelid = r.oid)
                AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_rewrite AS w WHERE w.ev_class = r.oid)", ['clock' => $table, 'records' => $records]);
        if (self::integer($relations['total'] ?? null) !== 2) {
            throw new StoreException('Idempotency requires two permanent, logged PostgreSQL tables without inheritance, triggers or rewrite rules, row-level security or policies, and with the required immediate primary keys.');
        }
    }

    /**
     * @template T
     * @param \Closure(int): T $operation
     * @return T
     */
    public function keyTransaction(#[\SensitiveParameter] Request $request, #[\SensitiveParameter] \Closure $operation): mixed
    {
        if ($this->concurrencyMode === ConcurrencyMode::ExclusiveClock) {
            return $this->transaction(fn (): mixed => $operation($this->now()));
        }
        try {
            return $this->transaction(fn (): mixed => $operation($this->sharedNow()), $request);
        } catch (ClockAdvanceRequired) {
            // The preliminary sample qualified for a shared lock, but time
            // advanced before the authoritative sample. No record was accessed.
            // Retry only after confirmed rollback, never upgrade in place.
            return $this->transaction(fn (): mixed => $operation($this->now()));
        }
    }

    private function lockIdentity(#[\SensitiveParameter] Request $request): string
    {
        // Keep the existing ASCII namespace and framing. A hash collision only
        // serializes unrelated keys; it never replaces the exact bytea identity.
        return 'componenta/idempotency:' . $this->schema . ':'
            . bin2hex($request->scope) . ':' . bin2hex($request->key);
    }

    /**
     * The key lock is already held. Sample time only after the clock row is locked.
     */
    private function sharedNow(): int
    {
        $this->guardTables();
        $table = $this->table('idempotency_clock');
        // The preliminary wall sample is used only to choose the lock mode.
        // If the persisted clock is already behind, take no shared tuple lock.
        // Under the store's monotonic clock invariant, an initially qualifying
        // row cannot become non-qualifying while waiting for its lock.
        $row = $this->one("WITH wall AS MATERIALIZED (
            SELECT floor(extract(epoch FROM clock_timestamp()))::bigint AS sample
        ), locked AS MATERIALIZED (
            SELECT clock.observed FROM ONLY $table AS clock CROSS JOIN wall
            WHERE clock.singleton = true AND clock.observed >= wall.sample FOR SHARE OF clock
        )
        SELECT observed, greatest(observed, floor(extract(epoch FROM clock_timestamp()))::bigint) AS instant FROM locked");
        if ($row === null) {
            // No shared tuple lock was acquired. The key lock and relation
            // guards are already held, so advancement needs no second BEGIN.
            // A missing clock row is rejected by exclusiveNow as well.
            return $this->exclusiveNow();
        }
        $observed = self::integer($row['observed'] ?? null);
        $now = self::integer($row['instant'] ?? null);
        if ($now < $observed) {
            throw new StoreException('Invalid idempotency clock observation.');
        }
        if ($now > $observed) {
            // Never upgrade a shared clock lock in place: concurrent upgrades
            // can deadlock. Roll back and take the exclusive path instead.
            throw new ClockAdvanceRequired();
        }
        return $now;
    }

    /**
     * Exclusive clock path for advancing time and administrative operations.
     * Excludes both shared per-key operations and other exclusive operations.
     */
    public function now(): int
    {
        $this->guardTables();
        return $this->exclusiveNow();
    }

    /** Storage relations have already been locked and validated. */
    private function exclusiveNow(): int
    {
        $table = $this->table('idempotency_clock');
        // Only after catalog validation may a statement mutate the clock.
        // Lock first, then sample the volatile time expression exactly once.
        // A data-modifying CTE removes a round trip when the clock advances;
        // it does not rewrite the tuple in an unchanged second.
        $row = $this->one("WITH locked AS MATERIALIZED (
            SELECT observed FROM ONLY $table WHERE singleton = true FOR UPDATE
        ), sampled AS MATERIALIZED (
            SELECT observed, greatest(observed, floor(extract(epoch FROM clock_timestamp()))::bigint) AS instant
            FROM locked
        ), advanced AS (
            UPDATE ONLY $table AS clock SET observed = sampled.instant
            FROM sampled WHERE clock.singleton = true AND sampled.instant > sampled.observed
            RETURNING clock.observed
        )
        SELECT observed, instant, (SELECT count(*) FROM advanced) AS updated FROM sampled");
        $observed = self::integer($row['observed'] ?? null);
        $now = self::integer($row['instant'] ?? null);
        $updated = self::integer($row['updated'] ?? null);
        if ($now < $observed || $updated !== ($now > $observed ? 1 : 0)) {
            throw new StoreException('Cannot persist the idempotency clock.');
        }
        return $now;
    }

    /** @return array<string, mixed> */
    private static function associativeRow(#[\SensitiveParameter] mixed $row): array
    {
        if (!is_array($row)) {
            throw new StoreException('Expected an associative PostgreSQL row.');
        }
        $result = [];
        foreach ($row as $key => $value) {
            if (!is_string($key)) {
                throw new StoreException('Invalid PostgreSQL column name.');
            }
            $result[$key] = $value;
        }
        return $result;
    }

    public static function integer(mixed $value): int
    {
        if (is_int($value)) {
            return $value;
        }
        if (is_string($value) && (string) (int) $value === $value) {
            return (int) $value;
        }
        throw new StoreException('Invalid integer in idempotency storage.');
    }

    public static function string(#[\SensitiveParameter] mixed $value): string
    {
        if (!is_string($value)) {
            throw new StoreException('Invalid string in idempotency storage.');
        }
        return $value;
    }
}
