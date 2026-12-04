<?php
declare(strict_types=1);

namespace Componenta\Idempotency\Cycle\Internal;

use Componenta\Idempotency\Request;

/** @internal Shared by the actual query and its correctness-checked EXPLAIN workload. */
final class UnknownDiscoveryQuery
{
    /** @param non-empty-string $table Trusted, quoted physical table identifier.
     * @return array{sql:non-empty-string,parameters:array<string,int|string>}
     */
    public static function build(string $table, int $now, int $limit, ?Request $after): array
    {
        $parameters = ['now' => $now, 'unknown_limit' => $limit, 'active_limit' => $limit, 'limit' => $limit];
        $unknownCursor = $activeCursor = '';
        if ($after !== null) {
            $scope = bin2hex($after->scope);
            $key = bin2hex($after->key);
            $unknownCursor = " AND (scope, operation_key) > (decode(:unknown_scope, 'hex'), decode(:unknown_key, 'hex'))";
            $activeCursor = " AND (scope, operation_key) > (decode(:active_scope, 'hex'), decode(:active_key, 'hex'))";
            $parameters += ['unknown_scope' => $scope, 'unknown_key' => $key, 'active_scope' => $scope, 'active_key' => $key];
        }

        // States are disjoint, and the global first N rows need at most N
        // candidates from either state. Each branch can use its own partial index.
        return [
            'sql' => "SELECT encode(scope, 'hex') AS scope_hex, encode(operation_key, 'hex') AS key_hex, fingerprint, attempt
                FROM (
                    (SELECT scope, operation_key, fingerprint, attempt FROM ONLY $table
                        WHERE state = 'unknown'$unknownCursor
                        ORDER BY scope, operation_key LIMIT CAST(:unknown_limit AS bigint))
                    UNION ALL
                    (SELECT scope, operation_key, fingerprint, attempt FROM ONLY $table
                        WHERE state = 'active' AND deadline <= :now$activeCursor
                        ORDER BY scope, operation_key LIMIT CAST(:active_limit AS bigint))
                ) AS candidates ORDER BY scope, operation_key LIMIT CAST(:limit AS bigint)",
            'parameters' => $parameters,
        ];
    }
}
