<?php
declare(strict_types=1);

namespace Componenta\Idempotency\Cycle\Internal;

use Componenta\Idempotency\StoreException;

/** @internal Shared clock acquisition needs an exclusive transaction; no key state was accessed. */
final class ClockAdvanceRequired extends StoreException
{
    public function __construct()
    {
        parent::__construct('The durable clock must advance in an exclusive transaction.');
    }
}
