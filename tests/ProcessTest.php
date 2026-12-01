<?php
declare(strict_types=1);

namespace Componenta\Idempotency\Cycle\Tests;

use Componenta\Idempotency\Cycle\Tests\Support\Process;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

final class ProcessTest extends TestCase
{
    public function testFragmentedLinesAndBufferedMessages(): void
    {
        $process = new Process([PHP_BINARY, '-r', 'echo "ab"; fflush(STDOUT); usleep(30000); echo "c\nsecond\n";']);
        try {
            self::assertSame("abc\n", $process->readLine());
            self::assertSame("second\n", $process->readLine());
            $process->waitForSuccess();
        } finally {
            $process->close();
        }
    }

    public function testCommandAndLargeDiagnosticStreamDoNotDeadlock(): void
    {
        $process = new Process([PHP_BINARY, '-r', 'fwrite(STDERR, str_repeat("x", 262144)); echo fgets(STDIN);']);
        try {
            $process->send("go\n");
            self::assertSame("go\n", $process->readLine());
            $process->waitForSuccess();
        } finally {
            $process->close();
        }
    }

    /** @return iterable<string,array{string,string}> */
    public static function readFailures(): iterable
    {
        yield 'silent worker' => ['sleep(4);', 'Timed out'];
        yield 'unfinished line' => ['echo "partial"; sleep(4);', 'Timed out'];
        yield 'early EOF' => ['echo "partial";', 'closed stdout'];
        yield 'oversized output' => ['echo str_repeat("x", 100000);', 'output limit'];
    }

    #[DataProvider('readFailures')]
    public function testReadFailuresAreBounded(string $script, string $message): void
    {
        $process = new Process([PHP_BINARY, '-r', $script]);
        try {
            $this->expectException(\RuntimeException::class);
            $this->expectExceptionMessage($message);
            $process->readLine(str_contains($message, 'Timed out') ? 150 : 5000);
        } finally {
            $process->close();
        }
    }

    /** @return iterable<string,array{string,string,int}> */
    public static function exitFailures(): iterable
    {
        yield 'worker hangs after reply' => ['echo "ready\n"; sleep(4);', 'Timed out', 150];
        yield 'unexpected extra response' => ['echo "ready\nextra\n";', 'unexpected output', 5000];
        yield 'nonzero exit' => ['echo "ready\n"; fwrite(STDERR, "diagnostic\n"); exit(7);', 'exit 7', 5000];
    }

    #[DataProvider('exitFailures')]
    public function testExitFailuresAreReported(string $script, string $message, int $timeout): void
    {
        $process = new Process([PHP_BINARY, '-r', $script]);
        try {
            self::assertSame("ready\n", $process->readLine());
            $this->expectException(\RuntimeException::class);
            $this->expectExceptionMessage($message);
            $process->waitForSuccess($timeout);
        } finally {
            $process->close();
        }
    }

    public function testFinalLineRequiresSuccessfulExit(): void
    {
        $process = new Process([PHP_BINARY, '-r', 'echo "done\n";']);
        try {
            self::assertSame("done\n", $process->readFinalLine());
        } finally {
            $process->close();
        }
    }

    #[DataProvider('exitFailures')]
    public function testFinalLineCannotHideAnUnsuccessfulExit(string $script, string $message, int $timeout): void
    {
        $process = new Process([PHP_BINARY, '-r', $script]);
        try {
            $this->expectException(\RuntimeException::class);
            $this->expectExceptionMessage($message);
            $process->readFinalLine(5000, $timeout);
        } finally {
            $process->close();
        }
    }
}
