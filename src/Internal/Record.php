<?php
declare(strict_types=1);

namespace Componenta\Idempotency\Cycle\Internal;

use Componenta\Idempotency\{Attempt, Claim, Completed, Conflict, InProgress, Request, RetentionDeadline, Retryable, StoreException, Unknown};

/** @internal Immutable snapshot of the locked store row. */
final readonly class Record
{
    private function __construct(
        public Attempt $attempt,
        public string $state,
        public int $deadline,
        public int $leaseSeconds,
        public int $retentionSeconds,
        #[\SensitiveParameter] private ?string $tokenHash,
        #[\SensitiveParameter] private ?string $payload,
    ) {}

    /** @param array<string, mixed> $row */
    public static function fromRow(Request $identity, #[\SensitiveParameter] array $row): self
    {
        $attempt = self::attemptFromRow($identity->scope, $identity->key, $row);
        $state = Connection::string($row['state'] ?? null);
        $token = $row['token_hash'] ?? null;
        $encoded = $row['payload'] ?? null;
        $payload = $encoded === null ? null : base64_decode(Connection::string($encoded), true);
        if ($payload === false || ($token !== null && !is_string($token))) {
            throw new StoreException('Invalid idempotency record encoding.');
        }
        $deadline = Connection::integer($row['deadline'] ?? null);
        $lease = Connection::integer($row['lease_seconds'] ?? null);
        $retention = Connection::integer($row['retention_seconds'] ?? null);
        // The installed schema also enforces these invariants. Reject a corrupt
        // projection before it can shorten retention or authorize a replacement.
        if ($lease < 1 || $retention < 1) {
            throw new StoreException('Invalid stored idempotency policy.');
        }
        if (!in_array($state, ['active', 'unknown', 'completed', 'retryable'], true)) {
            throw new StoreException('Invalid idempotency state.');
        }
        if ($token !== null && preg_match('/\A[0-9a-f]{64}\z/', $token) !== 1) {
            throw new StoreException('Invalid stored ownership hash.');
        }
        return new self($attempt, $state, $deadline, $lease, $retention, $token, $payload);
    }

    /** @param array<string,mixed> $row */
    public static function discoveredAttempt(#[\SensitiveParameter] array $row): Attempt
    {
        return self::attemptFromRow(
            self::decodeIdentity($row['scope_hex'] ?? null),
            self::decodeIdentity($row['key_hex'] ?? null),
            $row,
        );
    }

    private static function decodeIdentity(#[\SensitiveParameter] mixed $value): string
    {
        $hex = Connection::string($value);
        // PostgreSQL encode(bytea, 'hex') emits lowercase, complete byte pairs.
        // Validate before decoding to avoid PHP warnings on malformed projections.
        if (preg_match('/\A(?:[0-9a-f]{2}){1,255}\z/', $hex) !== 1) {
            throw new StoreException('Invalid stored identity.');
        }
        return pack('H*', $hex);
    }

    /** @param array<string,mixed> $row */
    private static function attemptFromRow(
        #[\SensitiveParameter] string $scope,
        #[\SensitiveParameter] string $key,
        #[\SensitiveParameter] array $row,
    ): Attempt {
        try {
            return new Attempt(new Request($scope, $key, Connection::string($row['fingerprint'] ?? null)),
                Connection::string($row['attempt'] ?? null));
        } catch (\InvalidArgumentException) {
            // Do not retain traces from constructing value objects with corrupt data.
            throw new StoreException('Invalid stored idempotency attempt.');
        }
    }

    /** @return array{state:string,deadline:int} */
    public function __debugInfo(): array
    {
        return ['state' => $this->state, 'deadline' => $this->deadline];
    }

    /** Adapter-internal compare-and-set guard; never expose or log this value. */
    public function ownershipHash(): ?string
    {
        return $this->tokenHash;
    }

    public function expired(int $now): bool
    {
        return ($this->state === 'completed' || $this->state === 'retryable') && RetentionDeadline::isExpired($this->deadline, $now);
    }

    public function unknown(int $now): bool
    {
        return $this->state === 'unknown' || ($this->state === 'active' && $now >= $this->deadline);
    }

    public function matches(Attempt $attempt): bool
    {
        return $this->attempt->id === $attempt->id
            && $this->attempt->request->scope === $attempt->request->scope
            && $this->attempt->request->key === $attempt->request->key
            && hash_equals($this->attempt->request->fingerprint, $attempt->request->fingerprint);
    }

    public function owned(#[\SensitiveParameter] Claim $claim): bool
    {
        return ($this->state === 'active' || $this->state === 'unknown') && $this->matches($claim->attempt)
            && $this->tokenHash !== null && hash_equals($this->tokenHash, hash('sha256', $claim->token()));
    }

    public function status(Request $request, int $now): InProgress|Unknown|Completed|Conflict|Retryable
    {
        if (!hash_equals($this->attempt->request->fingerprint, $request->fingerprint)) {
            return Conflict::FingerprintMismatch;
        }
        if ($this->unknown($now)) {
            return new Unknown($this->attempt);
        }
        return match ($this->state) {
            'active' => new InProgress($this->deadline),
            'completed' => new Completed($this->payload ?? throw new StoreException('Missing stored result.'), $this->deadline),
            'retryable' => new Retryable($this->deadline),
            default => throw new StoreException('Invalid idempotency state.'),
        };
    }
}
