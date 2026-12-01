<?php
declare(strict_types=1);

namespace Componenta\Idempotency\Cycle\Tests\Support;

/** A bounded line protocol over an owned PHP subprocess (Unix CI). */
final class Process
{
    private const MAX_OUTPUT_BYTES = 65536;

    /** @var resource|null */
    private $process = null;
    /** @var array<int,resource> */
    private array $pipes = [];
    private string $stdout = '';
    private string $stderr = '';

    /** @param list<string> $command */
    public function __construct(array $command)
    {
        $this->process = proc_open($command, [0 => ['pipe', 'r'], 1 => ['pipe', 'w'], 2 => ['pipe', 'w']], $this->pipes);
        if (!is_resource($this->process)) {
            throw new \RuntimeException('Could not launch the test subprocess.');
        }
        foreach ($this->pipes as $pipe) {
            if (!stream_set_blocking($pipe, false)) {
                $this->close();
                throw new \RuntimeException('Could not configure nonblocking process pipes.');
            }
        }
    }

    /** The worker protocol accepts one small command, followed by EOF. */
    public function send(#[\SensitiveParameter] string $command): void
    {
        if (!isset($this->pipes[0]) || strlen($command) > 4096) {
            throw new \RuntimeException('Invalid test subprocess command.');
        }
        $pipe = $this->pipes[0];
        try {
            if (fwrite($pipe, $command) !== strlen($command)) {
                throw new \RuntimeException('Could not send the complete test subprocess command.');
            }
        } finally {
            fclose($pipe);
            unset($this->pipes[0]);
        }
    }

    public function readLine(int $timeoutMilliseconds = 10000): string
    {
        $deadline = self::deadline($timeoutMilliseconds);
        while (true) {
            $position = strpos($this->stdout, "\n");
            if ($position !== false) {
                $line = substr($this->stdout, 0, $position + 1);
                $this->stdout = substr($this->stdout, $position + 1);
                return $line;
            }
            if (!isset($this->pipes[1]) || feof($this->pipes[1])) {
                throw new \RuntimeException('Test subprocess closed stdout before a complete line: ' . $this->stderr);
            }
            $remaining = $deadline - hrtime(true);
            if ($remaining <= 0) {
                throw new \RuntimeException('Timed out waiting for a test subprocess line: ' . $this->stderr);
            }
            $read = array_filter([$this->pipes[1], $this->pipes[2]], static fn ($pipe): bool => !feof($pipe));
            $write = $except = [];
            if (stream_select($read, $write, $except, intdiv($remaining, 1000000000), intdiv($remaining % 1000000000, 1000)) === false) {
                throw new \RuntimeException('Could not wait for test subprocess output.');
            }
            $this->drain();
        }
    }

    /** A final protocol message is valid only if the child exits successfully. */
    public function readFinalLine(int $readTimeoutMilliseconds = 10000, int $exitTimeoutMilliseconds = 5000): string
    {
        $line = $this->readLine($readTimeoutMilliseconds);
        $this->waitForSuccess($exitTimeoutMilliseconds);
        return $line;
    }

    public function waitForSuccess(int $timeoutMilliseconds = 5000): void
    {
        $deadline = self::deadline($timeoutMilliseconds);
        if (!is_resource($this->process)) {
            throw new \RuntimeException('Test subprocess is already closed.');
        }
        do {
            $this->drain();
            $status = proc_get_status($this->process);
            if (!$status['running']) {
                // The worker is gone; collect any final diagnostics and reject
                // extra protocol output rather than silently ignoring it.
                while ($this->drain()) {
                    if (hrtime(true) >= $deadline) {
                        throw new \RuntimeException('Timed out draining the test subprocess output.');
                    }
                }
                if ($status['exitcode'] !== 0 || $this->stdout !== '') {
                    throw new \RuntimeException('Test subprocess failed or emitted unexpected output (exit ' . $status['exitcode'] . '): ' . $this->stderr);
                }
                return;
            }
            if (hrtime(true) >= $deadline) {
                throw new \RuntimeException('Timed out waiting for the test subprocess to exit: ' . $this->stderr);
            }
            usleep(10000);
        } while (true);
    }

    private function drain(): bool
    {
        $received = false;
        foreach ([1, 2] as $index) {
            $pipe = $this->pipes[$index];
            $chunk = fread($pipe, 8192);
            if ($chunk === false) {
                throw new \RuntimeException('Could not read the test subprocess pipe.');
            }
            if ($chunk === '') {
                continue;
            }
            $received = true;
            if ($index === 1) {
                $this->stdout .= $chunk;
                if (strlen($this->stdout) > self::MAX_OUTPUT_BYTES) {
                    throw new \RuntimeException('Test subprocess exceeded the protocol output limit.');
                }
            } else {
                // Drain stderr even when stdout is silent so a full diagnostic
                // pipe cannot block the worker. Keep only a bounded prefix.
                $this->stderr .= substr($chunk, 0, self::MAX_OUTPUT_BYTES - strlen($this->stderr));
            }
        }
        return $received;
    }

    private static function deadline(int $timeoutMilliseconds): int
    {
        if ($timeoutMilliseconds < 1 || $timeoutMilliseconds > 60000) {
            throw new \InvalidArgumentException('Invalid test subprocess timeout.');
        }
        return hrtime(true) + $timeoutMilliseconds * 1000000;
    }

    public function close(): void
    {
        if (!is_resource($this->process)) {
            return;
        }
        if (proc_get_status($this->process)['running']) {
            proc_terminate($this->process, 9);
        }
        foreach ($this->pipes as $pipe) {
            if (is_resource($pipe)) {
                fclose($pipe);
            }
        }
        proc_close($this->process);
        $this->pipes = [];
        $this->process = null;
    }

    public function __destruct()
    {
        $this->close();
    }
}
