<?php
declare(strict_types=1);

namespace Componenta\Idempotency\Cycle\Tests;

use Componenta\Idempotency\Cycle\{DedicatedDatabaseFactory, PostgresStore, Schema};
use Cycle\Database\Config\Postgres\DsnConnectionConfig;
use Cycle\Database\Config\PostgresDriverConfig;
use Cycle\Database\Database;
use Cycle\Database\DatabaseInterface;
use Cycle\Database\Driver\DriverInterface;
use Cycle\Database\Driver\Postgres\PostgresDriver;

final class Fixture
{
    public readonly string $schema;
    private readonly DatabaseInterface $admin;
    /** @var list<DatabaseInterface> */
    private array $databases = [];

    public function __construct()
    {
        $this->schema = 'idempotency_test_' . bin2hex(random_bytes(8));
        $this->admin = self::database('public');
        $this->admin->getDriver(DatabaseInterface::WRITE)->execute('CREATE SCHEMA "' . $this->schema . '"');
        try {
            Schema::install($this->admin, $this->schema);
        } catch (\Throwable $e) {
            $this->close();
            throw $e;
        }
    }

    public static function database(string $schema, ?string $dsn = null, bool $emulated = false): DatabaseInterface
    {
        $dsn ??= getenv('IDEMPOTENCY_TEST_DSN') ?: null;
        if ($dsn === null || $dsn === '') {
            throw new \RuntimeException('Set IDEMPOTENCY_TEST_DSN to an isolated PostgreSQL test database.');
        }
        $password = getenv('IDEMPOTENCY_TEST_PASSWORD');
        $driver = PostgresDriver::create(new PostgresDriverConfig(
            connection: new DsnConnectionConfig(
                dsn: $dsn,
                user: (string) (getenv('IDEMPOTENCY_TEST_USER') ?: 'idempotency_test'),
                password: $password === false ? null : $password,
                options: [\PDO::ATTR_EMULATE_PREPARES => $emulated],
            ),
            schema: $schema,
            reconnect: false,
        ));
        return new Database('idempotency-tests', '', $driver);
    }

    public function connection(?string $dsn = null, bool $emulated = false): DatabaseInterface
    {
        return $this->databases[] = self::database($this->schema, $dsn, $emulated);
    }

    public function dedicatedConnection(?string $dsn = null): DatabaseInterface
    {
        $dsn ??= getenv('IDEMPOTENCY_TEST_DSN') ?: throw new \RuntimeException('Set IDEMPOTENCY_TEST_DSN.');
        $password = getenv('IDEMPOTENCY_TEST_PASSWORD');
        return $this->databases[] = DedicatedDatabaseFactory::create($dsn,
            (string) (getenv('IDEMPOTENCY_TEST_USER') ?: 'idempotency_test'),
            $password === false ? null : $password);
    }

    public function store(int $maxPayloadBytes = 16777216): PostgresStore
    {
        return new PostgresStore($this->connection(), $this->schema, 5000, $maxPayloadBytes);
    }

    public function table(string $name = 'idempotency_records'): string
    {
        return '"' . $this->schema . '"."' . $name . '"';
    }

    public function driver(): DriverInterface
    {
        return $this->admin->getDriver(DatabaseInterface::WRITE);
    }

    /** Advance only the test installation's logical clock; no timing-sensitive sleeps. */
    public function advance(int $seconds): void
    {
        $clock = $this->table('idempotency_clock');
        $this->driver()->execute("UPDATE $clock SET observed =
            greatest(observed, floor(extract(epoch FROM clock_timestamp()))::bigint) + :seconds", ['seconds' => $seconds]);
    }

    public function close(): void
    {
        foreach ($this->databases as $database) {
            $driver = $database->getDriver(DatabaseInterface::WRITE);
            // The fixture owns these sessions. Disconnect also discards transactions
            // on a backend terminated by a fault test, without attempting another SQL call.
            $driver->disconnect();
        }
        try {
            $this->driver()->execute('DROP SCHEMA "' . $this->schema . '" CASCADE');
        } finally {
            $this->driver()->disconnect();
        }
    }
}
