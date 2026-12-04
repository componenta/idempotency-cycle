<?php
declare(strict_types=1);

namespace Componenta\Idempotency\Cycle\Internal;

use Componenta\Idempotency\StoreException;

/** @internal Retains independent, sanitized cursor read and cleanup failures. */
final class CursorFailure extends StoreException
{
    public function __construct(
        #[\SensitiveParameter] \Throwable $readFailure,
        #[\SensitiveParameter] public readonly \Throwable $closeFailure,
    ) {
        parent::__construct('PostgreSQL cursor read and cleanup both failed.', 0, $readFailure);
    }
}
