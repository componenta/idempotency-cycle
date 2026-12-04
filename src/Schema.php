<?php
declare(strict_types=1);

namespace Componenta\Idempotency\Cycle;

use Componenta\Idempotency\Cycle\Internal\Connection;
use Cycle\Database\DatabaseInterface;

final class Schema
{
    /** Install once in an existing, dedicated schema; never silently replace records. */
    public static function install(#[\SensitiveParameter] DatabaseInterface $database, string $schema = 'public', int $timeoutMilliseconds = 5000): void
    {
        $connection = new Connection($database, $schema, $timeoutMilliseconds);
        $connection->transaction(static function () use ($connection): void {
            $clock = $connection->table('idempotency_clock');
            $records = $connection->table('idempotency_records');
            $connection->execute("CREATE TABLE $clock (
                singleton boolean PRIMARY KEY CHECK (singleton),
                observed bigint NOT NULL
            ) USING heap");
            $connection->execute("INSERT INTO $clock (singleton, observed)
                VALUES (true, floor(extract(epoch FROM clock_timestamp()))::bigint)");
            $connection->execute("CREATE TABLE $records (
                scope bytea NOT NULL CHECK (octet_length(scope) BETWEEN 1 AND 255),
                operation_key bytea NOT NULL CHECK (octet_length(operation_key) BETWEEN 1 AND 255),
                fingerprint text COLLATE \"C\" NOT NULL CHECK (fingerprint ~ '^[0-9a-f]{64}$'),
                attempt text COLLATE \"C\" NOT NULL CHECK (attempt ~ '^[0-9a-f]{32}$'),
                token_hash text COLLATE \"C\" CHECK (token_hash ~ '^[0-9a-f]{64}$'),
                state text COLLATE \"C\" NOT NULL CHECK (state IN ('active', 'unknown', 'completed', 'retryable')),
                deadline bigint NOT NULL,
                lease_seconds bigint NOT NULL CHECK (lease_seconds > 0),
                retention_seconds bigint NOT NULL CHECK (retention_seconds > 0),
                payload bytea,
                PRIMARY KEY (scope, operation_key),
                CHECK ((state IN ('active', 'unknown') AND token_hash IS NOT NULL AND payload IS NULL)
                    OR (state = 'completed' AND token_hash IS NULL AND payload IS NOT NULL)
                    OR (state = 'retryable' AND token_hash IS NULL AND payload IS NULL))
            ) USING heap");
            $connection->execute("CREATE INDEX idempotency_terminal_expiry ON $records (deadline, scope, operation_key)
                WHERE state IN ('completed', 'retryable')");
            $connection->execute("CREATE INDEX idempotency_unresolved_identity ON $records (scope, operation_key)
                INCLUDE (state, deadline, fingerprint, attempt) WHERE state IN ('active', 'unknown')");
            self::createDiscoveryIndexes($connection);
        });
    }

    /** One-time, transactional index migration for installations predating the split discovery query. */
    public static function upgradeDiscoveryIndexes(
        #[\SensitiveParameter] DatabaseInterface $database,
        string $schema = 'public',
        int $timeoutMilliseconds = 5000,
    ): void {
        $connection = new Connection($database, $schema, $timeoutMilliseconds);
        $connection->transaction(static function () use ($connection): void {
            $clock = $connection->table('idempotency_clock');
            $records = $connection->table('idempotency_records');
            // Take both relation locks before any clock-row lock. A concurrent
            // operation cannot hold a weaker table lock while waiting for us.
            $connection->execute("LOCK TABLE ONLY $clock, ONLY $records IN SHARE ROW EXCLUSIVE MODE");
            $connection->now(); // Validate the physical relations under those locks.
            self::createDiscoveryIndexes($connection);
        });
    }

    private static function createDiscoveryIndexes(Connection $connection): void
    {
        $records = $connection->table('idempotency_records');
        $connection->execute("CREATE INDEX idempotency_unknown_identity ON $records (scope, operation_key)
            INCLUDE (fingerprint, attempt) WHERE state = 'unknown'");
        $connection->execute("CREATE INDEX idempotency_active_deadline ON $records (deadline, scope, operation_key)
            INCLUDE (fingerprint, attempt) WHERE state = 'active'");
    }
}
