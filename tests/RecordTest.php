<?php
declare(strict_types=1);

namespace Componenta\Idempotency\Cycle\Tests;

use Componenta\Idempotency\{Attempt, Claim, Completed, Conflict, InProgress, Request, Retryable, StoreException, Unknown};
use Componenta\Idempotency\Cycle\Internal\{Connection, Record};
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/** Tests real row hydration and state predicates without opening a database. */
final class RecordTest extends TestCase
{
    private static function request(): Request
    {
        return Request::fromPayload("Scope\0\xff", "Key\0\x80", 'input');
    }

    /** @return array<string,mixed> */
    private static function row(string $state = 'active'): array
    {
        return [
            'fingerprint' => self::request()->fingerprint,
            'attempt' => str_repeat('a', 32),
            'state' => $state,
            'deadline' => '100',
            'lease_seconds' => '10',
            'retention_seconds' => 20,
            'token_hash' => in_array($state, ['active', 'unknown'], true) ? hash('sha256', str_repeat('b', 64)) : null,
            'payload' => $state === 'completed' ? base64_encode('result') : null,
        ];
    }

    /** @return iterable<string,array{string,int,bool,bool,class-string|null}> */
    public static function boundaries(): iterable
    {
        foreach ([99, 100, 101] as $now) {
            yield 'active at ' . $now => ['active', $now, false, $now >= 100, $now >= 100 ? Unknown::class : InProgress::class];
            yield 'unknown at ' . $now => ['unknown', $now, false, true, Unknown::class];
            yield 'completed at ' . $now => ['completed', $now, $now >= 100, false, $now >= 100 ? null : Completed::class];
            yield 'retryable at ' . $now => ['retryable', $now, $now >= 100, false, $now >= 100 ? null : Retryable::class];
        }
    }

    #[DataProvider('boundaries')]
    public function testStateAndExactDeadlinePredicates(string $state, int $now, bool $expired, bool $unknown, ?string $statusType): void
    {
        $request = self::request();
        $record = Record::fromRow($request, self::row($state));
        self::assertSame($expired, $record->expired($now));
        self::assertSame($unknown, $record->unknown($now));
        self::assertSame(100, $record->deadline);
        self::assertSame(10, $record->leaseSeconds);
        self::assertSame(20, $record->retentionSeconds);
        $claim = new Claim($record->attempt, str_repeat('b', 64));
        self::assertSame(in_array($state, ['active', 'unknown'], true), $record->owned($claim));

        // The store checks expired() before status(); an expired terminal row is
        // logically absent, not a result that can still be replayed.
        if ($statusType !== null) {
            $status = $record->status($request, $now);
            self::assertInstanceOf($statusType, $status);
            if ($status instanceof Unknown) {
                self::assertSame($record->attempt, $status->attempt);
            } elseif ($status instanceof InProgress) {
                self::assertSame(100, $status->leaseUntil);
            } else {
                self::assertSame(100, $status->expiresAt);
            }
            self::assertSame(Conflict::FingerprintMismatch, $record->status(
                Request::fromPayload($request->scope, $request->key, 'different'), $now));
        }
    }

    public function testOwnershipRequiresEveryIdentityAndCredentialComponent(): void
    {
        $request = self::request();
        $record = Record::fromRow($request, self::row());
        $id = $record->attempt->id;
        $token = str_repeat('b', 64);
        self::assertTrue($record->owned(new Claim(new Attempt($request, $id), $token)));
        foreach ([
            new Attempt(new Request(strtolower($request->scope), $request->key, $request->fingerprint), $id),
            new Attempt(new Request($request->scope, strtolower($request->key), $request->fingerprint), $id),
            new Attempt(new Request($request->scope, substr($request->key, 0, -1), $request->fingerprint), $id),
            new Attempt(Request::fromPayload($request->scope, $request->key, 'other input'), $id),
            new Attempt($request, str_repeat('c', 32)),
        ] as $other) {
            self::assertFalse($record->matches($other));
            self::assertFalse($record->owned(new Claim($other, $token)));
        }
        self::assertFalse($record->owned(new Claim($record->attempt, str_repeat('c', 64))));
        $metadataOnly = Record::fromRow($request, array_replace(self::row(), ['token_hash' => null]));
        self::assertFalse($metadataOnly->owned(new Claim($record->attempt, $token)));
        self::assertSame(['state' => 'active', 'deadline' => 100], $record->__debugInfo());
    }

    public function testTerminalStateRejectsOwnershipEvenWithAResidualMatchingHash(): void
    {
        foreach (['completed', 'retryable'] as $state) {
            // The database CHECK prevents such rows in a valid schema. Even
            // when a malformed projection retains a hash, state still fences it.
            $record = Record::fromRow(self::request(), array_replace(self::row($state), [
                'token_hash' => hash('sha256', str_repeat('b', 64)),
            ]));
            self::assertFalse($record->owned(new Claim($record->attempt, str_repeat('b', 64))));
        }
    }

    /** @return iterable<string,array{string}> */
    public static function payloads(): iterable
    {
        yield 'empty' => [''];
        yield 'zero' => ['0'];
        yield 'numeric-like string' => ['0e123456'];
        yield 'all byte values and wrapped base64' => [str_repeat(implode('', array_map(chr(...), range(0, 255))), 4)];
    }

    #[DataProvider('payloads')]
    public function testHydrationPreservesExactResultBytes(string $payload): void
    {
        $request = self::request();
        $row = array_replace(self::row('completed'), ['payload' => chunk_split(base64_encode($payload), 76, "\n")]);
        $record = Record::fromRow($request, $row);
        $result = $record->status($request, 99);
        self::assertInstanceOf(Completed::class, $result);
        self::assertSame($payload, $result->payload);
        self::assertSame(100, $result->expiresAt);
        self::assertNull($record->ownershipHash());
        self::assertSame(['state' => 'completed', 'deadline' => 100], $record->__debugInfo());
    }

    public function testConflictDoesNotRequireLoadingThePreviousPayload(): void
    {
        $request = self::request();
        $other = Request::fromPayload($request->scope, $request->key, 'different');
        $record = Record::fromRow($other, array_replace(self::row('completed'), ['payload' => null]));
        self::assertSame($request->fingerprint, $record->attempt->request->fingerprint);
        self::assertSame(Conflict::FingerprintMismatch, $record->status($other, 99));
        $this->expectException(StoreException::class);
        $this->expectExceptionMessage('Missing stored result');
        $record->status($request, 99);
    }

    /** @return iterable<string,array{array<string,mixed>}> */
    public static function malformedRows(): iterable
    {
        foreach ([
            'invalid base64' => ['payload' => '!'],
            'invalid payload type' => ['payload' => 123],
            'invalid token type' => ['token_hash' => 123],
            'missing fingerprint' => ['fingerprint' => null],
            'missing attempt' => ['attempt' => null],
            'malformed fingerprint' => ['fingerprint' => str_repeat('g', 64)],
            'malformed attempt' => ['attempt' => str_repeat('A', 32)],
            'missing deadline' => ['deadline' => null],
            'noncanonical lease' => ['lease_seconds' => '01'],
            'fractional retention' => ['retention_seconds' => '1.5'],
            'out of range deadline' => ['deadline' => (string) PHP_INT_MAX . '0'],
            'zero lease' => ['lease_seconds' => 0],
            'negative lease' => ['lease_seconds' => -1],
            'zero retention' => ['retention_seconds' => '0'],
            'negative retention' => ['retention_seconds' => '-1'],
            'unknown state label' => ['state' => 'invalid'],
            'empty ownership hash' => ['token_hash' => ''],
            'uppercase ownership hash' => ['token_hash' => str_repeat('A', 64)],
            'invalid ownership hash' => ['token_hash' => str_repeat('g', 64)],
            'short ownership hash' => ['token_hash' => str_repeat('a', 63)],
            'long ownership hash' => ['token_hash' => str_repeat('a', 65)],
        ] as $name => $override) {
            yield $name => [array_replace(self::row(), $override)];
        }
    }

    /** @param array<string,mixed> $row */
    #[DataProvider('malformedRows')]
    public function testMalformedStorageValuesFailClosed(array $row): void
    {
        $this->expectException(StoreException::class);
        Record::fromRow(self::request(), $row);
    }

    public function testDiscoveryHydratesExactBinaryIdentitiesAtMaximumLength(): void
    {
        $scope = substr(implode('', array_map(chr(...), range(0, 255))), 0, 255);
        $key = strrev($scope);
        $request = Request::fromPayload($scope, $key, 'input');
        $id = str_repeat('a', 32);
        $row = ['scope_hex' => bin2hex($scope), 'key_hex' => bin2hex($key),
            'fingerprint' => $request->fingerprint, 'attempt' => $id];
        self::assertEquals(new Attempt($request, $id), Record::discoveredAttempt($row));
        $row['scope_hex'] = '00';
        $row['key_hex'] = 'ff';
        self::assertEquals(new Attempt(new Request("\0", "\xff", $request->fingerprint), $id),
            Record::discoveredAttempt($row));
    }

    /** @return iterable<string,array{array<string,mixed>}> */
    public static function malformedDiscoveryRows(): iterable
    {
        $row = ['scope_hex' => '00', 'key_hex' => 'ff',
            'fingerprint' => self::request()->fingerprint, 'attempt' => str_repeat('a', 32)];
        foreach (['scope_hex', 'key_hex'] as $field) {
            foreach ([null, 1, '', '0', 'gg', 'FF', "00\n", str_repeat('00', 256)] as $i => $value) {
                yield "$field invalid value $i" => [array_replace($row, [$field => $value])];
            }
        }
        yield 'invalid discovery fingerprint' => [array_replace($row, ['fingerprint' => 'invalid'])];
        yield 'invalid discovery attempt' => [array_replace($row, ['attempt' => 'invalid'])];
    }

    /** @param array<string,mixed> $row */
    #[DataProvider('malformedDiscoveryRows')]
    public function testMalformedDiscoveryRowsFailClosedWithoutDecodingWarnings(array $row): void
    {
        $this->expectException(StoreException::class);
        Record::discoveredAttempt($row);
    }

    public function testExactSignedIntegerLimits(): void
    {
        foreach ([PHP_INT_MIN, -1, 0, 1, PHP_INT_MAX] as $value) {
            self::assertSame($value, Connection::integer($value));
            self::assertSame($value, Connection::integer((string) $value));
        }
    }
}
