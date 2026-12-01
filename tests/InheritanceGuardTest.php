<?php
declare(strict_types=1);

namespace Componenta\Idempotency\Cycle\Tests;

use Componenta\Idempotency\{Claim, Executor, Policy, Request, StoreException};
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

final class InheritanceGuardTest extends TestCase
{
    /** @return iterable<string,array{string,string,bool}> */
    public static function inheritedTables(): iterable
    {
        yield 'clock has a child' => ['idempotency_clock', 'observed bigint', true];
        yield 'records has a child' => ['idempotency_records', 'scope bytea', true];
        yield 'clock inherits a parent' => ['idempotency_clock', 'observed bigint', false];
        yield 'records inherits a parent' => ['idempotency_records', 'scope bytea', false];
    }

    #[DataProvider('inheritedTables')]
    public function testInheritanceIsRejectedEvenWhenRelatedTableIsEmpty(
        string $tableName,
        string $parentColumn,
        bool $hasChild,
    ): void {
        $fixture = new Fixture();
        try {
            $table = $fixture->table($tableName);
            $related = $fixture->table('inheritance_probe');
            $driver = $fixture->driver();
            if ($hasChild) {
                $driver->execute("CREATE TABLE $related () INHERITS ($table)");
            } else {
                $driver->execute("CREATE TABLE $related ($parentColumn)");
                $driver->execute("ALTER TABLE $table INHERIT $related");
            }
            $store = $fixture->store();
            $request = Request::fromPayload('schema', 'inheritance', 'body');
            $policy = new Policy(60, 120);
            $calls = 0;
            try {
                (new Executor($store, $policy))->execute($request, static function () use (&$calls): string {
                    ++$calls;
                    return 'must not run';
                });
                self::fail('An inheritance hierarchy was accepted.');
            } catch (StoreException $error) {
                self::assertStringContainsString('without inheritance', $error->getMessage());
            }
            self::assertSame(0, $calls);

            // Correct the schema and prove that the rejected operation neither
            // created a claim nor left the connection unusable.
            if (!$hasChild) {
                $driver->execute("ALTER TABLE $table NO INHERIT $related");
            }
            $driver->execute("DROP TABLE $related");
            self::assertNull($store->inspect($request));
            $claim = $store->acquire($request, $policy);
            self::assertInstanceOf(Claim::class, $claim);
            self::assertTrue($store->complete($claim, 'verified'));
        } finally {
            $fixture->close();
        }
    }
}
