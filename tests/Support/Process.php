<?php
declare(strict_types=1);

namespace Componenta\Idempotency\Cycle\Tests\Support;

/** A bounded line protocol over an owned PHP subprocess. */
final class Process
{
    private const MAX_OUTPUT_BYTES = 65536;

    /** @var resource|null */
    private $process = null;
    /** @var array<int,resource> */
    private array $pipes = [];
    /** @var array<int,resource> Temporary output files held open until the child exits on Windows. */
    private array $outputFiles = [];
    private string $stdout = '';
    private string $stderr = '';

    /** @param list<string> $command */
    public function __construct(array $command)
    {
        $descriptors = [['pipe', 'r'], ['pipe', 'w'], ['pipe', 'w']];
        $readers = [];
        if (PHP_OS_FAMILY === 'Windows') {
            // Windows process pipes cannot be selected or made nonblocking.
            // Use independent read offsets so polling never moves the child's write position.
            foreach ([1, 2] as $index) {
                $file = tmpfile();
                if ($file === false) {
                    throw new \RuntimeException('Could not create a test subprocess output file.');
                }
                $path = stream_get_meta_data($file)['uri'] ?? throw new \RuntimeException('Missing test output path.');
                $reader = fopen($path, 'rb');
                if ($reader === false) {
                    throw new \RuntimeException('Could not open a test subprocess output reader.');
                }
                $readers[$index] = $reader;
                $this->outputFiles[$index] = $descriptors[$index] = $file;
            }
        }

        $process = proc_open($command, $descriptors, $this->pipes);
        if (!is_resource($process)) {
            throw new \RuntimeException('Could not launch the test subprocess.');
        }
        $this->process = $process;
        if ($readers !== []) {
            $this->pipes += $readers;
            return;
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
            if (!is_resource($this->process) || !isset($this->pipes[1]) || ($this->outputFiles === [] && feof($this->pipes[1]))) {
                throw new \RuntimeException('Test subprocess closed stdout before a complete line: ' . $this->stderr);
            }
            $remaining = $deadline - hrtime(true);
            if ($remaining <= 0) {
                throw new \RuntimeException('Timed out waiting for a test subprocess line: ' . $this->stderr);
            }
            if ($this->outputFiles !== []) {
                // A temporary EOF is final only after the worker has exited.
                $running = proc_get_status($this->process)['running'];
                if (!$this->drain()) {
                    if (!$running) {
                        throw new \RuntimeException('Test subprocess closed stdout before a complete line: ' . $this->stderr);
                    }
                    usleep(min(10000, intdiv($remaining, 1000)));
                }
                continue;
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
        $this->outputFiles = [];
        $this->process = null;
    }

    public function __destruct()
    {
        $this->close();
    }
}
