<?php
declare(strict_types=1);

namespace Componenta\Idempotency\Cycle\Tests\Support;

/** Owns a single-use loopback protocol relay for a disposable database. */
final class CommitProxy
{
    private ?Process $process = null;
    public readonly string $dsn;

    public function __construct(string $mode, int $commitNumber = 1)
    {
        if (!in_array($mode, ['pass', 'before', 'after'], true)) {
            throw new \InvalidArgumentException('Invalid fault mode.');
        }
        if ($commitNumber < 1) {
            throw new \InvalidArgumentException('Invalid fault commit number.');
        }
        $dsn = (string) getenv('IDEMPOTENCY_TEST_DSN');
        if (!str_starts_with($dsn, 'pgsql:')) {
            throw new \RuntimeException('The relay requires a PostgreSQL test DSN.');
        }
        $options = [];
        $host = null;
        $port = '5432';
        foreach (explode(';', substr($dsn, 6)) as $part) {
            if ($part === '') {
                continue;
            }
            [$key, $value] = array_pad(explode('=', $part, 2), 2, '');
            switch (strtolower(trim($key))) {
                case 'host':
                    $host = $value;
                    break;
                case 'port':
                    $port = $value;
                    break;
                case 'hostaddr':
                case 'service':
                case 'sslmode':
                case 'gssencmode':
                    // These options must never bypass the local cleartext relay.
                    break;
                default:
                    $options[] = $part;
            }
        }
        if ($host === null || preg_match('/\A[a-zA-Z0-9.-]+\z/', $host) !== 1
            || preg_match('/\A[0-9]{1,5}\z/', $port) !== 1 || (int) $port < 1 || (int) $port > 65535) {
            throw new \RuntimeException('The relay requires a simple explicit TCP host and valid port in IDEMPOTENCY_TEST_DSN.');
        }
        $this->process = new Process([PHP_BINARY, __DIR__ . '/commit-proxy.php', $host, $port, $mode, (string) $commitNumber]);
        try {
            $ready = self::decodeResponse($this->process->readLine());
            if (!isset($ready['port']) || !is_int($ready['port']) || $ready['port'] < 1 || $ready['port'] > 65535) {
                throw new \RuntimeException('The test relay did not report a valid local port.');
            }
            $this->dsn = 'pgsql:' . implode(';', [
                'host=127.0.0.1', 'port=' . $ready['port'], 'sslmode=disable', 'gssencmode=disable', ...$options,
            ]);
        } catch (\Throwable $e) {
            $this->close();
            throw $e;
        }
    }

    /** @return array<string,mixed> */
    public function awaitFault(): array
    {
        $process = $this->process ?? throw new \LogicException('The test relay is closed.');
        return self::decodeResponse($process->readFinalLine());
    }

    /** @return array<string,mixed> */
    private static function decodeResponse(string $line): array
    {
        $response = json_decode($line, true, 8, JSON_THROW_ON_ERROR);
        if (!is_array($response)) {
            throw new \RuntimeException('Invalid test relay response.');
        }
        return $response;
    }

    public function close(): void
    {
        $this->process?->close();
        $this->process = null;
    }

    public function __destruct()
    {
        $this->close();
    }
}
