<?php
declare(strict_types=1);

namespace Componenta\Idempotency\Cycle\Internal;

use Componenta\Idempotency\StoreException;
use Cycle\Database\DatabaseInterface;
use Cycle\Database\Driver\DriverInterface;

/** @internal */
final class Connection
{
    private readonly DriverInterface $driver;
    private bool $unusable = false;

    public function __construct(
        DatabaseInterface $database,
        private readonly string $schema,
        private readonly int $timeoutMilliseconds,
    ) {
        if (preg_match('/\A[a-z_][a-z0-9_]{0,62}\z/', $schema) !== 1) {
            throw new \InvalidArgumentException('Use an explicit lowercase ASCII PostgreSQL schema name.');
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
            throw new StoreException('Cannot initialize PostgreSQL idempotency connection.', 0, $e);
        }
    }

    /** @template T
     * @param callable(): T $operation
     * @return T
     */
    public function transaction(callable $operation): mixed
    {
        if ($this->unusable) {
            throw new StoreException('Discard this connection after an unconfirmed transaction outcome.');
        }
        $beginAttempted = false;
        $begun = false;
        $commitAttempted = false;
        try {
            if ($this->driver->getTransactionLevel() !== 0) {
                throw new StoreException('Idempotency operations require an independent write transaction.');
            }
            $beginAttempted = true;
            $begun = $this->driver->beginTransaction();
            if (!$begun) {
                throw new StoreException('The driver did not confirm transaction start.');
            }
            $this->execute('SET TRANSACTION ISOLATION LEVEL READ COMMITTED, READ WRITE');
            $this->execute('SET LOCAL search_path = pg_catalog, pg_temp');
            $context = $this->one("SELECT set_config('statement_timeout', :statement_timeout, true),
                set_config('lock_timeout', :lock_timeout, true),
                set_config('synchronous_commit', CASE WHEN current_setting('synchronous_commit') = 'remote_apply'
                    THEN 'remote_apply' ELSE 'on' END, true),
                pg_current_xact_id()::text AS xid, pg_backend_pid() AS pid,
                current_setting('server_version_num') AS version", [
                'statement_timeout' => $this->timeoutMilliseconds . 'ms',
                'lock_timeout' => $this->timeoutMilliseconds . 'ms',
            ]);
            $xid = self::string($context['xid'] ?? null);
            $pid = self::integer($context['pid'] ?? null);
            if (self::integer($context['version'] ?? null) < 160000) {
                throw new StoreException('PostgreSQL 16 or newer is required.');
            }
            $result = $operation();
            $commitAttempted = true;
            if (!$this->driver->commitTransaction()) {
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
            if ($commitAttempted || ($beginAttempted && !$begun)) {
                $this->unusable = true;
                throw new StoreException('Transaction outcome unconfirmed; discard the connection and inspect authoritative state.', 0, $e);
            }
            if ($begun) {
                try {
                    if (!$this->driver->rollbackTransaction()) {
                        throw new StoreException('The driver did not confirm rollback.');
                    }
                } catch (\Throwable $rollback) {
                    $this->unusable = true;
                    throw new StoreException('Rollback unconfirmed; discard the connection and inspect authoritative state.', 0, $rollback);
                }
            }
            throw $e instanceof StoreException ? $e : new StoreException('PostgreSQL idempotency operation failed.', 0, $e);
        }
    }

    public function table(string $name): string
    {
        return '"' . $this->schema . '"."' . $name . '"';
    }

    /** @param array<string, int|string|null> $parameters
     * @return array<string, mixed>|null
     */
    public function one(string $sql, #[\SensitiveParameter] array $parameters = []): ?array
    {
        $statement = $this->driver->query($sql, $parameters);
        try {
            $row = $statement->fetch();
            return $row === false ? null : self::associativeRow($row);
        } finally {
            $statement->close();
        }
    }

    /** @param array<string, int|string|null> $parameters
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
            return $rows;
        } finally {
            $statement->close();
        }
    }

    /** @param array<string, int|string|null> $parameters */
    public function execute(string $sql, #[\SensitiveParameter] array $parameters = []): int
    {
        return $this->driver->execute($sql, $parameters);
    }

    /**
     * Lock the durable high-water mark before sampling database time.
     * Held until commit, this also serializes all operations in this store.
     */
    public function now(): int
    {
        $table = $this->table('idempotency_clock');
        if ($this->one("SELECT observed FROM $table WHERE singleton = true FOR UPDATE") === null) {
            throw new StoreException('Missing idempotency clock row; inspect the installation.');
        }
        $row = $this->one("UPDATE $table SET observed = greatest(observed, floor(extract(epoch FROM clock_timestamp()))::bigint)
            WHERE singleton = true RETURNING observed");
        return self::integer($row['observed'] ?? null);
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
