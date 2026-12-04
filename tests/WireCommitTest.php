<?php
declare(strict_types=1);

namespace Componenta\Idempotency\Cycle\Tests;

use Componenta\Idempotency\{Claim, Completed, ExecutionBlockedException, Executor, InProgress, Policy, Request, StoreException, UncertainExecutionException, Unknown};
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
        // Keep the intended COMMIT fault independent of a wall-clock boundary.
        $this->fixture->advance(86400);
    }

    protected function tearDown(): void
    {
        $this->fixture->close();
    }

    public static function profiles(): iterable
    {
        yield 'borrowed' => [false];
        yield 'dedicated' => [true];
    }

    #[DataProvider('profiles')]
    public function testUnfaultedRelaySupportsAcquisitionCompletionAndReplay(bool $dedicated): void
    {
        $proxy = new CommitProxy('pass');
        try {
            $store = new PostgresStore($dedicated ? $this->fixture->dedicatedConnection($proxy->dsn)
                : $this->fixture->connection($proxy->dsn), $this->fixture->schema);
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
        return [
            'borrowed before' => ['before', false],
            'borrowed after' => ['after', false],
            'dedicated before' => ['before', true],
            'dedicated after' => ['after', true],
        ];
    }

    #[DataProvider('boundaries')]
    public function testLostClaimCommitNeverInvokesTheOperation(string $boundary, bool $dedicated): void
    {
        $proxy = new CommitProxy($boundary);
        try {
            $store = new PostgresStore($dedicated ? $this->fixture->dedicatedConnection($proxy->dsn)
                : $this->fixture->connection($proxy->dsn), $this->fixture->schema);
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
            self::assertSame(['boundary' => $boundary, 'commit' => 1], $proxy->awaitFault());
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
    public function testLostSettlementCommitPreservesTheAuthoritativeOutcome(string $boundary, bool $dedicated): void
    {
        $request = Request::fromPayload('wire', 'complete-' . $boundary, 'body');
        $policy = new Policy(60, 120);
        $fresh = $this->fixture->store();
        $claim = $fresh->acquire($request, $policy);
        self::assertInstanceOf(Claim::class, $claim);
        $proxy = new CommitProxy($boundary);
        try {
            $store = new PostgresStore($dedicated ? $this->fixture->dedicatedConnection($proxy->dsn)
                : $this->fixture->connection($proxy->dsn), $this->fixture->schema);
            try {
                $store->complete($claim, "\0verified");
                self::fail('A faulted settlement was acknowledged.');
            } catch (StoreException) {
                self::assertSame(['boundary' => $boundary, 'commit' => 1], $proxy->awaitFault());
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

    #[DataProvider('boundaries')]
    public function testExecutorNeverRepeatsCallbackAfterLostCompletionCommit(string $boundary, bool $dedicated): void
    {
        $proxy = new CommitProxy($boundary, 2);
        try {
            $store = new PostgresStore($dedicated ? $this->fixture->dedicatedConnection($proxy->dsn)
                : $this->fixture->connection($proxy->dsn), $this->fixture->schema);
            $request = Request::fromPayload('wire', 'executor-complete-' . $boundary, 'body');
            $policy = new Policy(60, 120);
            $payload = "\0verified\xff";
            $calls = 0;
            $operation = static function () use (&$calls, $payload): string {
                ++$calls;
                return $payload;
            };
            $attempt = null;
            try {
                (new Executor($store, $policy))->execute($request, $operation);
                self::fail('Executor acknowledged a faulted completion.');
            } catch (UncertainExecutionException $error) {
                self::assertSame(1, $calls);
                self::assertEquals($request, $error->attempt->request);
                self::assertInstanceOf(StoreException::class, $error->getPrevious());
                self::assertInstanceOf(StoreException::class, $error->recordingFailure);
                self::assertStringContainsString('Discard this physical write driver', $error->recordingFailure->getMessage());
                $attempt = $error->attempt;
            }
            self::assertSame(['boundary' => $boundary, 'commit' => 2], $proxy->awaitFault());
            self::assertNotNull($attempt);

            $fresh = $this->fixture->store();
            $executor = new Executor($fresh, $policy);
            if ($boundary === 'before') {
                self::assertInstanceOf(InProgress::class, $fresh->inspect($request));
                $this->fixture->advance(60);
                try {
                    $executor->execute($request, $operation);
                    self::fail('An expired but unresolved claim was executed again.');
                } catch (ExecutionBlockedException $error) {
                    self::assertInstanceOf(Unknown::class, $error->reason);
                    self::assertSame($attempt->id, $error->reason->attempt->id);
                }
                self::assertSame(1, $calls);
                // The fixture knows the original definitive result. A real caller
                // must independently establish it before resolving the attempt.
                self::assertTrue($fresh->resolveCompleted($attempt, $payload));
            }
            $result = $fresh->inspect($request);
            self::assertInstanceOf(Completed::class, $result);
            self::assertSame($payload, $result->payload);
            self::assertSame($payload, $executor->execute($request, $operation));
            self::assertSame(1, $calls);
        } finally {
            $proxy->close();
        }
    }
}
