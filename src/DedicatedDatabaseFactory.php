<?php
declare(strict_types=1);

namespace Componenta\Idempotency\Cycle;

use Cycle\Database\Config\Postgres\DsnConnectionConfig;
use Cycle\Database\Config\PostgresDriverConfig;
use Cycle\Database\Database;
use Cycle\Database\DatabaseInterface;
use Componenta\Idempotency\Cycle\Internal\DedicatedPostgresDriver;

/** Creates a new, dedicated, lazily connected Cycle database for idempotency. */
final class DedicatedDatabaseFactory
{
    public static function create(
        #[\SensitiveParameter] string $dsn,
        #[\SensitiveParameter] ?string $user = null,
        #[\SensitiveParameter] ?string $password = null,
        int $statementTimeoutMilliseconds = 5000,
        int $connectTimeoutSeconds = 5,
        int $idleTransactionTimeoutMilliseconds = 30000,
    ): DatabaseInterface {
        if (!str_starts_with($dsn, 'pgsql:') || strlen($dsn) === 6) {
            throw new \InvalidArgumentException('A nonempty PostgreSQL PDO DSN is required.');
        }

        if ($user === '' || $password === '') {
            throw new \InvalidArgumentException('Use null instead of empty database credentials.');
        }

        if ($statementTimeoutMilliseconds < 1 || $statementTimeoutMilliseconds > 2147483647
            || $idleTransactionTimeoutMilliseconds < 1 || $idleTransactionTimeoutMilliseconds > 2147483647) {
            throw new \InvalidArgumentException('Dedicated PostgreSQL session timeouts must be positive 32-bit milliseconds.');
        }
        if ($connectTimeoutSeconds < 2 || $connectTimeoutSeconds > 2147483647) {
            throw new \InvalidArgumentException('Connection timeout must be between 2 and 2147483647 seconds.');
        }

        $connection = new DsnConnectionConfig(
            dsn: $dsn,
            user: $user,
            password: $password,
            options: [
                \PDO::ATTR_ERRMODE => \PDO::ERRMODE_EXCEPTION,
                \PDO::ATTR_EMULATE_PREPARES => false,
                // Native extended-protocol parameters without a separate
                // server-side PREPARE round trip for each uncached statement.
                \Pdo\Pgsql::ATTR_DISABLE_PREPARES => true,
                \PDO::ATTR_PERSISTENT => false,
                \PDO::ATTR_TIMEOUT => $connectTimeoutSeconds,
            ],
        );
        $driver = DedicatedPostgresDriver::withTimeouts(new PostgresDriverConfig(
            connection: $connection,
            schema: 'pg_catalog',
            driver: DedicatedPostgresDriver::class,
            reconnect: false,
            queryCache: false,
            options: [
                'logInterpolatedQueries' => false,
                'logQueryParameters' => false,
            ],
        ), $statementTimeoutMilliseconds, $idleTransactionTimeoutMilliseconds);

        return new Database('idempotency', '', $driver);
    }
}
