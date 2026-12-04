<?php
declare(strict_types=1);

namespace Componenta\Idempotency\Cycle\Internal;

use Componenta\Idempotency\StoreException;
use Cycle\Database\Config\PostgresDriverConfig;
use Cycle\Database\Driver\Postgres\PostgresDriver;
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

    /**
     * @param non-empty-string $query
     * @param iterable<array-key,mixed> $parameters
     */
    // Cycle's non-generic StatementInterface extends Traversable without an item type.
    // @phpstan-ignore missingType.iterableValue
    protected function statement(string $query, #[\SensitiveParameter] iterable $parameters = [], bool $retry = true): StatementInterface
    {
        // Cycle 2.24 retries connection failures outside transactions even with
        // reconnect=false. Never retry confirmation on another backend.
        return parent::statement($query, $parameters, false);
    }
}
