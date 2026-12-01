<?php
declare(strict_types=1);

// Test-only, cleartext PostgreSQL protocol relay. Never point it at production.
if (count($argv) !== 5) {
    throw new InvalidArgumentException('Expected host, port, mode and commit number.');
}
[$script, $host, $port, $mode, $commitNumber] = $argv;
if (!in_array($mode, ['pass', 'before', 'after'], true)) {
    throw new InvalidArgumentException('Invalid fault mode.');
}
if ((int) $commitNumber < 1 || (string) (int) $commitNumber !== $commitNumber) {
    throw new InvalidArgumentException('Invalid fault commit number.');
}
$commitNumber = (int) $commitNumber;
$server = stream_socket_server('tcp://127.0.0.1:0', $errno, $error);
if ($server === false) {
    throw new RuntimeException($error, $errno);
}
$address = stream_socket_get_name($server, false);
fwrite(STDOUT, json_encode(['port' => (int) substr($address, strrpos($address, ':') + 1)], JSON_THROW_ON_ERROR) . "\n");
fflush(STDOUT);
$front = stream_socket_accept($server, 10);
if ($front === false) {
    throw new RuntimeException('No test client connected.');
}
$back = stream_socket_client('tcp://' . $host . ':' . $port, $errno, $error, 5);
if ($back === false) {
    throw new RuntimeException($error, $errno);
}
stream_set_timeout($front, 10);
stream_set_timeout($back, 10);
$read = static function ($stream, int $length): string {
    if ($length < 0 || $length > 128 * 1024 * 1024) {
        throw new RuntimeException('Invalid test protocol frame length.');
    }
    $data = '';
    while (strlen($data) < $length) {
        $part = fread($stream, $length - strlen($data));
        if ($part === false || $part === '') {
            throw new RuntimeException('Test protocol peer closed before a complete frame.');
        }
        $data .= $part;
    }
    return $data;
};
$write = static function ($stream, string $data): void {
    while ($data !== '') {
        $length = fwrite($stream, $data);
        if ($length === false || $length === 0) {
            throw new RuntimeException('Could not forward a test protocol frame.');
        }
        $data = substr($data, $length);
    }
};
do {
    $length = $read($front, 4);
    $body = $read($front, unpack('Nlength', $length)['length'] - 4);
    $protocol = unpack('Nversion', substr($body, 0, 4))['version'];
    if ($protocol === 80877103 || $protocol === 80877104) {
        $write($front, 'N');
    } else {
        $write($back, $length . $body);
    }
} while ($protocol === 80877103 || $protocol === 80877104);

$commits = 0;
$suppress = false;
$committed = false;
$deadline = hrtime(true) + 30_000_000_000;
while (hrtime(true) < $deadline) {
    $streams = [$front, $back];
    $writable = $exception = [];
    if (stream_select($streams, $writable, $exception, 1) === false) {
        throw new RuntimeException('Test proxy select failed.');
    }
    foreach ($streams as $source) {
        $type = fread($source, 1);
        if ($type === '' && feof($source)) {
            exit(0);
        }
        if ($type === false || $type === '') {
            throw new RuntimeException('Missing test protocol message type.');
        }
        $length = $read($source, 4);
        $body = $read($source, unpack('Nlength', $length)['length'] - 4);
        if ($source === $front) {
            if ($type === 'Q' && strtoupper(trim($body, " \t\n\r\0;")) === 'COMMIT'
                && ++$commits === $commitNumber) {
                if ($mode === 'before') {
                    fclose($front);
                    fclose($back);
                    echo json_encode(['boundary' => 'before', 'commit' => $commits], JSON_THROW_ON_ERROR), PHP_EOL;
                    exit(0);
                }
                $suppress = $mode === 'after';
            }
            $write($back, $type . $length . $body);
        } elseif (!$suppress) {
            $write($front, $type . $length . $body);
        } else {
            if ($type === 'C' && $body === "COMMIT\0") {
                $committed = true;
            }
            if ($type === 'Z') {
                // Confirm a COMMIT command tag and idle ReadyForQuery, not ROLLBACK.
                if (!$committed || $body !== 'I') {
                    throw new RuntimeException('The server did not commit the faulted transaction.');
                }
                fclose($front);
                fclose($back);
                echo json_encode(['boundary' => 'after', 'commit' => $commits], JSON_THROW_ON_ERROR), PHP_EOL;
                exit(0);
            }
        }
    }
}
throw new RuntimeException('Test proxy exceeded its bounded lifetime.');
