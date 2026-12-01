<?php
declare(strict_types=1);

namespace Componenta\Idempotency\Cycle\Tests;

use Componenta\Idempotency\{Claim, Completed, Executor, InProgress, Policy, Request, StoreException, Unknown};
use Componenta\Idempotency\Cycle\PostgresStore;
use Componenta\Idempotency\Cycle\Tests\Support\CommitProxy;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

final class WireCommitTest extends TestCase
{
    private Fixture $fixture;

    protected function setUp(): void
    {
        $this->fixture = new Fixture();
    }

    protected function tearDown(): void
    {
        $this->fixture->close();
    }

    public function testUnfaultedRelaySupportsAcquisitionCompletionAndReplay(): void
    {
        $proxy = new CommitProxy('pass');
        try {
            $store = new PostgresStore($this->fixture->connection($proxy->dsn), $this->fixture->schema);
            $request = Request::fromPayload('wire', 'control', 'body');
            $claim = $store->acquire($request, new Policy(60, 120));
            self::assertInstanceOf(Claim::class, $claim);
            self::assertTrue($store->complete($claim, "\0saved"));
            $result = $store->inspect($request);
            self::assertInstanceOf(Completed::class, $result);
            self::assertSame("\0saved", $result->payload);
        } finally {
            $proxy->close();
        }
    }

    public static function boundaries(): array
    {
        return [['before'], ['after']];
    }

    #[DataProvider('boundaries')]
    public function testLostClaimCommitNeverInvokesTheOperation(string $boundary): void
    {
        $proxy = new CommitProxy($boundary);
        try {
            $store = new PostgresStore($this->fixture->connection($proxy->dsn), $this->fixture->schema);
            $request = Request::fromPayload('wire', 'acquire-' . $boundary, 'body');
            $policy = new Policy(60, 120);
            $calls = 0;
            try {
                (new Executor($store, $policy))->execute($request, static function () use (&$calls): string {
                    ++$calls;
                    return 'unexpected';
                });
                self::fail('A faulted commit was acknowledged.');
            } catch (StoreException) {
                self::assertSame(0, $calls);
            }
            self::assertSame(['boundary' => $boundary], $proxy->read());
            $fresh = $this->fixture->store();
            if ($boundary === 'before') {
                self::assertNull($fresh->inspect($request));
                self::assertInstanceOf(Claim::class, $fresh->acquire($request, $policy));
            } else {
                self::assertInstanceOf(InProgress::class, $fresh->inspect($request));
                $this->fixture->advance(60);
                self::assertInstanceOf(Unknown::class, $fresh->acquire($request, $policy));
            }
        } finally {
            $proxy->close();
        }
    }

    #[DataProvider('boundaries')]
    public function testLostSettlementCommitPreservesTheAuthoritativeOutcome(string $boundary): void
    {
        $request = Request::fromPayload('wire', 'complete-' . $boundary, 'body');
        $policy = new Policy(60, 120);
        $fresh = $this->fixture->store();
        $claim = $fresh->acquire($request, $policy);
        self::assertInstanceOf(Claim::class, $claim);
        $proxy = new CommitProxy($boundary);
        try {
            $store = new PostgresStore($this->fixture->connection($proxy->dsn), $this->fixture->schema);
            try {
                $store->complete($claim, "\0verified");
                self::fail('A faulted settlement was acknowledged.');
            } catch (StoreException) {
                self::assertSame(['boundary' => $boundary], $proxy->read());
            }
            if ($boundary === 'before') {
                self::assertInstanceOf(InProgress::class, $fresh->inspect($request));
                self::assertTrue($fresh->markUnknown($claim));
                self::assertInstanceOf(Unknown::class, $fresh->acquire($request, $policy));
                self::assertTrue($fresh->complete($claim, "\0verified"));
            } else {
                self::assertFalse($fresh->markUnknown($claim));
                self::assertFalse($fresh->abandon($claim));
            }
            $result = $fresh->inspect($request);
            self::assertInstanceOf(Completed::class, $result);
            self::assertSame("\0verified", $result->payload);
        } finally {
            $proxy->close();
        }
    }
}
