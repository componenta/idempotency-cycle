<?php
declare(strict_types=1);

namespace Componenta\Idempotency\Cycle\Tests;

use Componenta\Idempotency\{Claim, Completed, Executor, Policy, Request, StoreException};
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

final class StorageHooksGuardTest extends TestCase
{
    /** @return iterable<string,array{string,string,string}> */
    public static function primaryKeyConfigurations(): iterable
    {
        foreach ([
            'idempotency_clock' => ['singleton', 'observed'],
            'idempotency_records' => ['scope, operation_key', 'attempt'],
        ] as $table => [$correct, $wrong]) {
            yield "$table missing primary key" => [$table, $correct, ''];
            yield "$table wrong primary key" => [$table, $correct, "PRIMARY KEY ($wrong)"];
            yield "$table deferrable primary key" => [$table, $correct, "PRIMARY KEY ($correct) DEFERRABLE"];
        }
    }

    #[DataProvider('primaryKeyConfigurations')]
    public function testInvalidIdentityConstraintsPreventAccessEvenWithExistingRecords(
        string $tableName,
        string $correct,
        string $replacement,
    ): void {
        $fixture = new Fixture();
        try {
            $store = $fixture->store();
            $policy = new Policy(60, 120);
            $retained = Request::fromPayload('schema', 'retained', 'body');
            $new = Request::fromPayload('schema', 'new', 'body');
            $claim = $store->acquire($retained, $policy);
            self::assertInstanceOf(Claim::class, $claim);
            self::assertTrue($store->complete($claim, 'saved result'));

            // A missing identity constraint could permit ambiguous lookups
            // or replacement of an expired incarnation next to a live one.
            $table = $fixture->table($tableName);
            $constraint = $tableName . '_pkey';
            $driver = $fixture->driver();
            $driver->execute("ALTER TABLE $table DROP CONSTRAINT $constraint");
            if ($replacement !== '') {
                $driver->execute("ALTER TABLE $table ADD CONSTRAINT $constraint $replacement");
            }
            $calls = 0;
            $executor = new Executor($store, $policy);
            foreach ([$retained, $new] as $request) {
                try {
                    $executor->execute($request, static function () use (&$calls): string {
                        ++$calls;
                        return 'must not run';
                    });
                    self::fail('An invalid identity constraint was accepted.');
                } catch (StoreException $error) {
                    self::assertStringContainsString('required immediate primary keys', $error->getMessage());
                }
            }
            self::assertSame(0, $calls);
            if ($replacement !== '') {
                $driver->execute("ALTER TABLE $table DROP CONSTRAINT $constraint");
            }
            $driver->execute("ALTER TABLE $table ADD CONSTRAINT $constraint PRIMARY KEY ($correct)");

            $result = $store->inspect($retained);
            self::assertInstanceOf(Completed::class, $result);
            self::assertSame('saved result', $result->payload);
            self::assertNull($store->inspect($new));
            self::assertInstanceOf(Claim::class, $store->acquire($new, $policy));
        } finally {
            $fixture->close();
        }
    }

    /** @return iterable<string,array{string,string}> */
    public static function rowSecurityConfigurations(): iterable
    {
        foreach (['idempotency_clock', 'idempotency_records'] as $table) {
            yield "$table enabled RLS" => [$table, 'enabled'];
            yield "$table forced RLS" => [$table, 'forced'];
            yield "$table dormant policy" => [$table, 'policy'];
        }
    }

    #[DataProvider('rowSecurityConfigurations')]
    public function testUnsupportedRowSecurityFailsClosedWithoutDependingOnRoleBypass(
        string $tableName,
        string $configuration,
    ): void {
        $fixture = new Fixture();
        try {
            $store = $fixture->store();
            $policy = new Policy(60, 120);
            $retained = Request::fromPayload('schema', 'retained', 'body');
            $new = Request::fromPayload('schema', 'new', 'body');
            $claim = $store->acquire($retained, $policy);
            self::assertInstanceOf(Claim::class, $claim);
            self::assertTrue($store->complete($claim, 'saved result'));
            $table = $fixture->table($tableName);
            $driver = $fixture->driver();
            if ($configuration === 'policy') {
                // A policy is unsupported even if row-level security is off.
                $driver->execute("CREATE POLICY guard_probe ON $table USING (false)");
            } elseif ($configuration === 'forced') {
                $driver->execute("ALTER TABLE $table FORCE ROW LEVEL SECURITY");
            } else {
                $driver->execute("ALTER TABLE $table ENABLE ROW LEVEL SECURITY");
            }

            $calls = 0;
            $executor = new Executor($store, $policy);
            foreach ([$retained, $new] as $request) {
                try {
                    $executor->execute($request, static function () use (&$calls): string {
                        ++$calls;
                        return 'must not run';
                    });
                    self::fail('Unsupported row security was accepted.');
                } catch (StoreException $error) {
                    self::assertStringContainsString('row-level security or policies', $error->getMessage());
                }
            }
            self::assertSame(0, $calls);
            if ($configuration === 'policy') {
                $driver->execute("DROP POLICY guard_probe ON $table");
            } elseif ($configuration === 'forced') {
                $driver->execute("ALTER TABLE $table NO FORCE ROW LEVEL SECURITY");
            } else {
                $driver->execute("ALTER TABLE $table DISABLE ROW LEVEL SECURITY");
            }
            $result = $store->inspect($retained);
            self::assertInstanceOf(Completed::class, $result);
            self::assertSame('saved result', $result->payload);
            self::assertNull($store->inspect($new));
            self::assertInstanceOf(Claim::class, $store->acquire($new, $policy));
        } finally {
            $fixture->close();
        }
    }

    /** @return iterable<string,array{string,string,bool}> */
    public static function hooks(): iterable
    {
        yield 'clock trigger' => ['idempotency_clock', 'trigger', false];
        yield 'records trigger' => ['idempotency_records', 'trigger', false];
        yield 'disabled trigger' => ['idempotency_records', 'trigger', true];
        yield 'clock rule' => ['idempotency_clock', 'rule', false];
        yield 'records rule' => ['idempotency_records', 'rule', false];
        yield 'disabled rule' => ['idempotency_records', 'rule', true];
    }

    #[DataProvider('hooks')]
    public function testStorageHooksAreRejectedBeforeAccessingRecords(
        string $tableName,
        string $kind,
        bool $disabled,
    ): void {
        $fixture = new Fixture();
        try {
            $table = $fixture->table($tableName);
            $function = $fixture->table('guard_probe_function');
            $driver = $fixture->driver();
            if ($kind === 'trigger') {
                // On the clock, this can prevent a new high-water mark from
                // persisting. On the records, it can remove a newly acquired
                // claim even though INSERT reported one affected row.
                $body = $tableName === 'idempotency_clock'
                    ? 'BEGIN NEW.observed := OLD.observed; RETURN NEW; END;'
                    : "BEGIN DELETE FROM $table WHERE scope = NEW.scope AND operation_key = NEW.operation_key; RETURN NULL; END;";
                $event = $tableName === 'idempotency_clock' ? 'BEFORE UPDATE' : 'AFTER INSERT';
                $driver->execute("CREATE FUNCTION $function() RETURNS trigger LANGUAGE plpgsql AS " . '$body$' . $body . '$body$');
                $driver->execute("CREATE TRIGGER guard_probe $event ON $table FOR EACH ROW EXECUTE FUNCTION $function()");
                if ($disabled) {
                    $driver->execute("ALTER TABLE $table DISABLE TRIGGER guard_probe");
                }
            } else {
                $driver->execute("CREATE RULE guard_probe AS ON UPDATE TO $table DO INSTEAD NOTHING");
                if ($disabled) {
                    $driver->execute("ALTER TABLE $table DISABLE RULE guard_probe");
                }
            }

            $store = $fixture->store();
            $request = Request::fromPayload('schema', 'storage-hook', 'body');
            $policy = new Policy(60, 120);
            $calls = 0;
            // Inspect must fail too, not merely a mutation that PostgreSQL
            // itself might reject (e.g. INSERT ON CONFLICT with rewrite rules).
            foreach ([
                static fn () => $store->inspect($request),
                static function () use ($store, $request, $policy, &$calls): string {
                    return (new Executor($store, $policy))->execute($request, static function () use (&$calls): string {
                        ++$calls;
                        return 'must not run';
                    });
                },
            ] as $operation) {
                try {
                    $operation();
                    self::fail('An unsupported storage hook was accepted.');
                } catch (StoreException $error) {
                    self::assertStringContainsString('triggers or rewrite rules', $error->getMessage());
                }
            }
            self::assertSame(0, $calls);

            if ($kind === 'trigger') {
                $driver->execute("DROP TRIGGER guard_probe ON $table");
                $driver->execute("DROP FUNCTION $function()");
            } else {
                $driver->execute("DROP RULE guard_probe ON $table");
            }
            // Reuse the same store after correcting the schema. The rejection
            // must have rolled back normally, without leaving a claim.
            self::assertNull($store->inspect($request));
            $claim = $store->acquire($request, $policy);
            self::assertInstanceOf(Claim::class, $claim);
            self::assertTrue($store->complete($claim, 'verified'));
            $result = $store->inspect($request);
            self::assertInstanceOf(Completed::class, $result);
            self::assertSame('verified', $result->payload);
        } finally {
            $fixture->close();
        }
    }
}
