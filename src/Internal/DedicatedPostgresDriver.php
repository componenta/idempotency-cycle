<?php
declare(strict_types=1);

namespace Componenta\Idempotency\Cycle\Internal;

use Componenta\Idempotency\StoreException;
use Cycle\Database\Config\PostgresDriverConfig;
use Cycle\Database\Driver\Postgres\PostgresDriver;
use Cycle\Database\Driver\Statement;
use Cycle\Database\StatementInterface;

/** @internal Used only by the dedicated factory; borrowed drivers are not changed. */
final class DedicatedPostgresDriver extends PostgresDriver
{
    private int $statementTimeoutMilliseconds = 5000;
    private int $idleTransactionTimeoutMilliseconds = 30000;

    public static function withTimeouts(
        #[\SensitiveParameter] PostgresDriverConfig $config,
        int $statementTimeoutMilliseconds,
        int $idleTransactionTimeoutMilliseconds,
    ): self {
        $driver = parent::create($config);
        $driver->statementTimeoutMilliseconds = $statementTimeoutMilliseconds;
        $driver->idleTransactionTimeoutMilliseconds = $idleTransactionTimeoutMilliseconds;
        return $driver;
    }

    protected function createPDO(): \PDO
    {
        $pdo = parent::createPDO();
        // The driver-specific flag is not part of Cycle's generic PDO option
        // contract. Apply it on the actual native connection instead.
        if (!$pdo instanceof \PDO || !$pdo->setAttribute(\Pdo\Pgsql::ATTR_DISABLE_PREPARES, true)) {
            throw new StoreException('Cannot initialize native PostgreSQL parameter execution.');
        }
        // Install a finite session baseline, also effective outside the store's
        // SET LOCAL transaction settings (including commit confirmation).
        if ($pdo->exec('SET statement_timeout = ' . $this->statementTimeoutMilliseconds) === false
            || $pdo->exec('SET idle_in_transaction_session_timeout = ' . $this->idleTransactionTimeoutMilliseconds) === false) {
            throw new StoreException('Cannot initialize dedicated PostgreSQL session timeouts.');
        }
        return $pdo;
    }

    /** Initialize only an adapter-owned, native PostgreSQL transaction. */
    public function initializeStoreTransaction(int $timeoutMilliseconds): void
    {
        if ($timeoutMilliseconds < 1 || $timeoutMilliseconds > 2147483647) {
            throw new \InvalidArgumentException('Invalid PostgreSQL timeout.');
        }
        $pdo = $this->getPDO();
        if (!$pdo instanceof \PDO || !$pdo->inTransaction() || $this->getTransactionLevel() !== 1) {
            throw new StoreException('Dedicated PostgreSQL transaction is not active.');
        }
        // PDO::exec uses the simple protocol for this fixed, parameter-free
        // batch. Only a validated integer is embedded. The local settings are
        // all established before assigning an XID or acquiring any lock.
        if ($pdo->exec("SET TRANSACTION ISOLATION LEVEL READ COMMITTED, READ WRITE;
            SET LOCAL search_path TO pg_catalog, pg_temp;
            SET LOCAL row_security = off;
            SET LOCAL statement_timeout = $timeoutMilliseconds;
            SET LOCAL lock_timeout = $timeoutMilliseconds") === false) {
            throw new StoreException('Cannot initialize dedicated PostgreSQL transaction.');
        }
    }

    /**
     * @param non-empty-string $query
     * @param iterable<array-key,mixed> $parameters
     */
    // Cycle's non-generic StatementInterface extends Traversable without an item type.
    // @phpstan-ignore missingType.iterableValue
    protected function statement(string $query, #[\SensitiveParameter] iterable $parameters = [], bool $retry = true): StatementInterface
    {
        // Cycle 2.24 interpolates all bound values when a statement fails,
        // even with logging disabled. It can exhaust PHP memory or embed
        // binary results in diagnostic SQL before Connection sanitizes it.
        // Keep native binding and Cycle's exception classification, but never
        // interpolate parameters, log the statement, or retry on another backend.
        try {
            $statement = $this->bindParameters($this->prepare($query), $parameters);
            if (!$statement->execute()) {
                throw new StoreException('Dedicated PostgreSQL statement execution failed.');
            }
            return new Statement($statement);
        } catch (\Throwable $failure) {
            throw $this->mapException($failure, $query);
        }
    }
}
