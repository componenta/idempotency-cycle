<?php
declare(strict_types=1);

namespace Componenta\Idempotency\Cycle\Tests;

use Componenta\Idempotency\{Completed, ExecutionBlockedException, Executor, Policy, Request, StoreException, UncertainExecutionException, Unknown};
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

final class ExecutorFailureTest extends TestCase
{
    /** @return iterable<string,array{string}> */
    public static function callbackFailures(): iterable
    {
        yield 'exception' => ['throw'];
        yield 'invalid result type' => ['invalid'];
        yield 'result exceeds store limit' => ['limit'];
    }

    #[DataProvider('callbackFailures')]
    public function testExecutorRecordsUncertaintyAndBlocksFurtherExecution(string $failure): void
    {
        $fixture = new Fixture();
        try {
            $request = Request::fromPayload('executor', $failure, 'body');
            $policy = new Policy(60, 120);
            $store = $fixture->store($failure === 'limit' ? 0 : 16777216);
            $calls = 0;
            $original = new \RuntimeException('Callback failed.');
            $operation = static function () use (&$calls, $original, $failure): mixed {
                ++$calls;
                return match ($failure) {
                    'throw' => throw $original,
                    'invalid' => 42,
                    default => 'too large',
                };
            };

            $attempt = null;
            try {
                (new Executor($store, $policy))->execute($request, $operation);
                self::fail('The failed execution returned successfully.');
            } catch (UncertainExecutionException $error) {
                self::assertEquals($request, $error->attempt->request);
                self::assertNull($error->recordingFailure);
                $attempt = $error->attempt;
                match ($failure) {
                    'throw' => self::assertSame($original, $error->getPrevious()),
                    'invalid' => self::assertInstanceOf(\UnexpectedValueException::class, $error->getPrevious()),
                    default => self::assertInstanceOf(StoreException::class, $error->getPrevious()),
                };
            }

            self::assertNotNull($attempt);
            self::assertSame(1, $calls);
            $fresh = $fixture->store();
            $executor = new Executor($fresh, $policy);
            foreach ([0, 3600] as $advance) {
                if ($advance !== 0) {
                    $fixture->advance($advance);
                }
                $unknown = $fresh->inspect($request);
                self::assertInstanceOf(Unknown::class, $unknown);
                self::assertSame($attempt->id, $unknown->attempt->id);
                self::assertSame(0, $fresh->pruneExpired());
                try {
                    $executor->execute($request, $operation);
                    self::fail('An unresolved operation was invoked again.');
                } catch (ExecutionBlockedException $error) {
                    self::assertInstanceOf(Unknown::class, $error->reason);
                    self::assertSame($attempt->id, $error->reason->attempt->id);
                }
                self::assertSame(1, $calls);
            }

            // Administrative settlement represents an independently verified result.
            self::assertTrue($fresh->resolveCompleted($attempt, 'verified'));
            $result = $fresh->inspect($request);
            self::assertInstanceOf(Completed::class, $result);
            self::assertSame('verified', $executor->execute($request, $operation));
            self::assertSame(1, $calls);
        } finally {
            $fixture->close();
        }
    }
}
