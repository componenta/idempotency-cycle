<?php
declare(strict_types=1);

namespace Componenta\Idempotency\Cycle\Tests;

use Componenta\Idempotency\{Claim, Completed, Executor, Policy, Request, StoreException};
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

final class StorageHooksGuardTest extends TestCase
{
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
