<?php
declare(strict_types=1);

namespace Componenta\Idempotency\Cycle\Internal;

use Componenta\Idempotency\StoreException;

/** @internal Diagnostic details for an unconfirmed transaction outcome. */
final class TransactionFailure extends StoreException
{
    public function __construct(
        string $message,
        #[\SensitiveParameter] \Throwable $failure,
        #[\SensitiveParameter] public readonly ?\Throwable $rollbackFailure = null,
        #[\SensitiveParameter] public readonly ?\Throwable $disconnectFailure = null,
    ) {
        parent::__construct($message, 0, $failure);
    }
}
