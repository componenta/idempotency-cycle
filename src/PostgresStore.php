<?php
declare(strict_types=1);

namespace Componenta\Idempotency\Cycle;

use Componenta\Idempotency\{Attempt, Claim, Completed, Conflict, InProgress, Policy, PrunableStoreInterface, RecoveryStoreInterface, Request, Retryable, StoreException, StoreInterface, Unknown, UnknownAttemptProviderInterface};
use Componenta\Idempotency\Cycle\Internal\{Connection, Record};
use Cycle\Database\DatabaseInterface;

final class PostgresStore implements StoreInterface, RecoveryStoreInterface, PrunableStoreInterface, UnknownAttemptProviderInterface
{
    private readonly Connection $connection;
    private readonly string $table;

    public function __construct(
        #[\SensitiveParameter] DatabaseInterface $database,
        string $schema = 'public',
        int $timeoutMilliseconds = 5000,
        private readonly int $maxPayloadBytes = 16777216,
        private readonly int $maxBatchSize = 1000,
    ) {
        if ($maxPayloadBytes < 0 || $maxPayloadBytes > 67108864) {
            throw new \InvalidArgumentException('Payload limit must be between 0 and 64 MiB.');
        }
        if ($maxBatchSize < 100 || $maxBatchSize > 10000) {
            throw new \InvalidArgumentException('Batch size must be between 100 and 10000.');
        }
        $this->connection = new Connection($database, $schema, $timeoutMilliseconds);
        $this->table = $this->connection->table('idempotency_records');
    }

    #[\Override]
    public function acquire(Request $request, Policy $policy): Claim|InProgress|Unknown|Completed|Conflict
    {
        return $this->connection->transaction(function () use ($request, $policy): Claim|InProgress|Unknown|Completed|Conflict {
            $now = $this->connection->now();
            $record = $this->record($request, $now, true);
            if ($record !== null && !$record->expired($now)) {
                $status = $record->status($request, $now);
                if (!$status instanceof Retryable) {
                    return $status;
                }
            }
            $deadline = self::deadline($now, $policy->leaseSeconds);
            // Validate settlement feasibility before creating a new attempt.
            self::deadline($now, $policy->retentionSeconds);
            $claim = new Claim(new Attempt($request, bin2hex(random_bytes(16))), bin2hex(random_bytes(32)));
            $parameters = self::identity($request) + [
                'fingerprint' => $request->fingerprint, 'attempt' => $claim->attempt->id,
                'token_hash' => hash('sha256', $claim->token()), 'deadline' => $deadline,
                'lease' => $policy->leaseSeconds, 'retention' => $policy->retentionSeconds,
            ];
            if ($record === null) {
                $changed = $this->connection->execute("INSERT INTO $this->table
                    (scope, operation_key, fingerprint, attempt, token_hash, state, deadline, lease_seconds, retention_seconds, payload)
                    VALUES (decode(:scope, 'hex'), decode(:key, 'hex'), :fingerprint, :attempt, :token_hash, 'active', :deadline, :lease, :retention, NULL)
                    ON CONFLICT (scope, operation_key) DO NOTHING", $parameters);
            } else {
                // In addition to the store clock lock, guard replacement against
                // an unexpected change of the previously observed incarnation.
                $changed = $this->connection->execute("UPDATE ONLY $this->table SET
                    fingerprint = :fingerprint, attempt = :attempt, token_hash = :token_hash,
                    state = 'active', deadline = :deadline, lease_seconds = :lease,
                    retention_seconds = :retention, payload = NULL
                    WHERE scope = decode(:scope, 'hex') AND operation_key = decode(:key, 'hex')
                    AND attempt = :old_attempt AND fingerprint = :old_fingerprint
                    AND state = :old_state AND deadline = :old_deadline
                    AND token_hash IS NOT DISTINCT FROM NULLIF(:old_token_hash, '')",
                    $parameters + self::expected($record));
            }
            if ($changed !== 1) {
                throw new StoreException('Expected exactly one acquired record.');
            }
            return $claim;
        });
    }

    #[\Override]
    public function inspect(Request $request): InProgress|Unknown|Completed|Conflict|Retryable|null
    {
        return $this->connection->transaction(function () use ($request): InProgress|Unknown|Completed|Conflict|Retryable|null {
            $now = $this->connection->now();
            $record = $this->record($request, $now, true);
            return $record === null || $record->expired($now) ? null : $record->status($request, $now);
        });
    }

    #[\Override]
    public function renew(#[\SensitiveParameter] Claim $claim): bool
    {
        return $this->ownerMutation($claim, function (#[\SensitiveParameter] Record $record, int $now): bool {
            if ($record->unknown($now)) {
                return false;
            }
            $this->change($record, 'active',
                max($record->deadline, self::deadline($now, $record->leaseSeconds)));
            return true;
        });
    }

    #[\Override]
    public function complete(#[\SensitiveParameter] Claim $claim, #[\SensitiveParameter] string $payload): bool
    {
        return $this->ownerMutation($claim, fn (#[\SensitiveParameter] Record $record, int $now): bool => $this->settle($record, $now, $payload));
    }

    #[\Override]
    public function markUnknown(#[\SensitiveParameter] Claim $claim): bool
    {
        return $this->ownerMutation($claim, function (#[\SensitiveParameter] Record $record, int $now): bool {
            $this->change($record, 'unknown', $record->deadline);
            return true;
        });
    }

    #[\Override]
    public function abandon(#[\SensitiveParameter] Claim $claim): bool
    {
        return $this->ownerMutation($claim, fn (#[\SensitiveParameter] Record $record, int $now): bool => $this->settle($record, $now, null));
    }

    #[\Override]
    public function resolveCompleted(Attempt $attempt, #[\SensitiveParameter] string $payload): bool
    {
        return $this->recoveryMutation($attempt, fn (#[\SensitiveParameter] Record $record, int $now): bool => $this->settle($record, $now, $payload));
    }

    #[\Override]
    public function resolveRetryable(Attempt $attempt): bool
    {
        return $this->recoveryMutation($attempt, fn (#[\SensitiveParameter] Record $record, int $now): bool => $this->settle($record, $now, null));
    }

    #[\Override]
    public function findUnknown(int $limit = 100, ?Request $after = null): array
    {
        $this->validateLimit($limit);
        return $this->connection->transaction(function () use ($limit, $after): array {
            $now = $this->connection->now();
            $cursor = $after === null ? '' : " AND (scope, operation_key) > (decode(:scope, 'hex'), decode(:key, 'hex'))";
            $rows = $this->connection->all("SELECT encode(scope, 'hex') AS scope_hex, encode(operation_key, 'hex') AS key_hex, fingerprint, attempt
                FROM ONLY $this->table WHERE state IN ('active', 'unknown') AND (state = 'unknown' OR deadline <= :now)$cursor
                ORDER BY scope, operation_key LIMIT CAST(:limit AS bigint)",
                ['now' => $now, 'limit' => $limit] + ($after === null ? [] : self::identity($after)));
            $attempts = [];
            foreach ($rows as $row) {
                $scope = hex2bin(Connection::string($row['scope_hex'] ?? null));
                $key = hex2bin(Connection::string($row['key_hex'] ?? null));
                if ($scope === false || $key === false) {
                    throw new StoreException('Invalid stored identity.');
                }
                $attempts[] = new Attempt(new Request($scope, $key, Connection::string($row['fingerprint'] ?? null)),
                    Connection::string($row['attempt'] ?? null));
            }
            return $attempts;
        });
    }

    #[\Override]
    public function pruneExpired(int $limit = 100): int
    {
        $this->validateLimit($limit);
        return $this->connection->transaction(function () use ($limit): int {
            $now = $this->connection->now();
            return $this->connection->execute("DELETE FROM ONLY $this->table AS r USING (
                SELECT scope, operation_key, attempt, state, deadline FROM ONLY $this->table
                WHERE state IN ('completed', 'retryable') AND deadline <= :now
                ORDER BY deadline, scope, operation_key LIMIT CAST(:limit AS bigint)
            ) AS expired WHERE r.scope = expired.scope AND r.operation_key = expired.operation_key
                AND r.attempt = expired.attempt AND r.state = expired.state AND r.deadline = expired.deadline",
                ['now' => $now, 'limit' => $limit]);
        });
    }

    /** @param callable(Record,int):bool $mutation */
    private function ownerMutation(#[\SensitiveParameter] Claim $claim, #[\SensitiveParameter] callable $mutation): bool
    {
        return $this->connection->transaction(function () use ($claim, $mutation): bool {
            $now = $this->connection->now();
            $record = $this->record($claim->attempt->request, $now, false, true);
            return $record !== null && $record->owned($claim) && $mutation($record, $now);
        });
    }

    /** @param callable(Record,int):bool $mutation */
    private function recoveryMutation(Attempt $attempt, #[\SensitiveParameter] callable $mutation): bool
    {
        return $this->connection->transaction(function () use ($attempt, $mutation): bool {
            $now = $this->connection->now();
            $record = $this->record($attempt->request, $now, false, true);
            return $record !== null && $record->unknown($now) && $record->matches($attempt) && $mutation($record, $now);
        });
    }

    private function settle(#[\SensitiveParameter] Record $record, int $now, #[\SensitiveParameter] ?string $payload): bool
    {
        if ($payload !== null && strlen($payload) > $this->maxPayloadBytes) {
            throw new StoreException('Result exceeds the configured payload limit.');
        }
        $deadline = self::deadline($now, $record->retentionSeconds);
        $payloadExpression = $payload === null ? 'NULL' : "decode(:payload, 'base64')";
        $parameters = self::identity($record->attempt->request) + self::expected($record) + [
            'state' => $payload === null ? 'retryable' : 'completed', 'deadline' => $deadline,
        ];
        if ($payload !== null) {
            $parameters['payload'] = base64_encode($payload);
        }
        $changed = $this->connection->execute("UPDATE ONLY $this->table SET state = :state, deadline = :deadline,
            token_hash = NULL, payload = $payloadExpression
            WHERE scope = decode(:scope, 'hex') AND operation_key = decode(:key, 'hex')
            AND attempt = :old_attempt AND fingerprint = :old_fingerprint
            AND state = :old_state AND deadline = :old_deadline
                    AND token_hash IS NOT DISTINCT FROM NULLIF(:old_token_hash, '')", $parameters);
        if ($changed !== 1) {
            throw new StoreException('Expected exactly one settled record.');
        }
        return true;
    }

    private function change(#[\SensitiveParameter] Record $record, string $state, int $deadline): void
    {
        // Ownership was checked under the transaction's clock lock. An identical
        // transition needs no new row version; keep the commit confirmation.
        if ($record->state === $state && $record->deadline === $deadline) {
            return;
        }
        $changed = $this->connection->execute("UPDATE ONLY $this->table SET state = :state, deadline = :deadline
            WHERE scope = decode(:scope, 'hex') AND operation_key = decode(:key, 'hex')
            AND attempt = :old_attempt AND fingerprint = :old_fingerprint
            AND state = :old_state AND deadline = :old_deadline
                    AND token_hash IS NOT DISTINCT FROM NULLIF(:old_token_hash, '')",
            self::identity($record->attempt->request) + self::expected($record) + ['state' => $state, 'deadline' => $deadline]);
        if ($changed !== 1) {
            throw new StoreException('Expected exactly one changed record.');
        }
    }

    private function record(Request $request, int $now, bool $readPayload = false, bool $readOwner = false): ?Record
    {
        $parameters = self::identity($request);
        $payload = 'NULL';
        $token = $readOwner ? 'token_hash' : 'NULL';
        if ($readPayload) {
            // Do not fetch or encode large results for conflicts or expired records.
            $payload = "CASE WHEN state = 'completed' AND fingerprint = :fingerprint
                AND deadline > :now THEN encode(payload, 'base64') ELSE NULL END";
            $parameters['fingerprint'] = $request->fingerprint;
            $parameters['now'] = $now;
        }
        $row = $this->connection->one("SELECT fingerprint, attempt, $token AS token_hash, state, deadline,
            lease_seconds, retention_seconds, $payload AS payload FROM ONLY $this->table
            WHERE scope = decode(:scope, 'hex') AND operation_key = decode(:key, 'hex')", $parameters);
        return $row === null ? null : Record::fromRow($request, $row);
    }

    /** @return array{scope:string,key:string} */
    private static function identity(Request $request): array
    {
        return ['scope' => bin2hex($request->scope), 'key' => bin2hex($request->key)];
    }

    /** @return array{old_attempt:string,old_fingerprint:string,old_state:string,old_deadline:int,old_token_hash:string} */
    private static function expected(#[\SensitiveParameter] Record $record): array
    {
        return [
            'old_attempt' => $record->attempt->id,
            'old_fingerprint' => $record->attempt->request->fingerprint,
            'old_state' => $record->state,
            'old_deadline' => $record->deadline,
            'old_token_hash' => $record->ownershipHash() ?? '',
        ];
    }

    private static function deadline(int $now, int $seconds): int
    {
        if ($now > PHP_INT_MAX - $seconds) {
            throw new StoreException('Timestamp overflow.');
        }
        return $now + $seconds;
    }

    private function validateLimit(int $limit): void
    {
        if ($limit < 1 || $limit > $this->maxBatchSize) {
            throw new \InvalidArgumentException('Limit must be positive and within the configured maximum batch size.');
        }
    }

    /** @return array{maxPayloadBytes:int} */
    public function __debugInfo(): array
    {
        return ['maxPayloadBytes' => $this->maxPayloadBytes];
    }

    private function __clone() {}

    /** @return array<string,mixed> */
    public function __serialize(): array
    {
        throw new \LogicException('Database stores must not be serialized.');
    }

    /** @param array<array-key,mixed> $data */
    public function __unserialize(array $data): void
    {
        throw new \LogicException('Database stores must not be unserialized.');
    }
}
