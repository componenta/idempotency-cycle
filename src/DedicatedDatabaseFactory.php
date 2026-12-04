<?php
declare(strict_types=1);

namespace Componenta\Idempotency\Cycle;

use Cycle\Database\Config\Postgres\DsnConnectionConfig;
use Cycle\Database\Config\PostgresDriverConfig;
use Cycle\Database\Database;
use Cycle\Database\DatabaseInterface;
use Cycle\Database\Driver\Postgres\PostgresDriver;

/** Creates a new, dedicated, lazily connected Cycle database for idempotency. */
final class DedicatedDatabaseFactory
{
    public static function create(
        #[\SensitiveParameter] string $dsn,
        #[\SensitiveParameter] ?string $user = null,
        #[\SensitiveParameter] ?string $password = null,
    ): DatabaseInterface {
        if (!str_starts_with($dsn, 'pgsql:') || strlen($dsn) === 6) {
            throw new \InvalidArgumentException('A nonempty PostgreSQL PDO DSN is required.');
        }

        if ($user === '' || $password === '') {
            throw new \InvalidArgumentException('Use null instead of empty database credentials.');
        }

        $connection = new DsnConnectionConfig(
            dsn: $dsn,
            user: $user,
            password: $password,
            options: [
                \PDO::ATTR_ERRMODE => \PDO::ERRMODE_EXCEPTION,
                \PDO::ATTR_EMULATE_PREPARES => false,
                \PDO::ATTR_PERSISTENT => false,
            ],
        );
        $driver = PostgresDriver::create(new PostgresDriverConfig(
            connection: $connection,
            schema: 'pg_catalog',
            reconnect: false,
            queryCache: false,
            options: [
                'logInterpolatedQueries' => false,
                'logQueryParameters' => false,
            ],
        ));

        return new Database('idempotency', '', $driver);
    }
}
