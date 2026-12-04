<?php
declare(strict_types=1);

namespace Componenta\Idempotency\Cycle;

/** Choose the locking profile explicitly according to the database trust boundary. */
enum ConcurrencyMode
{
    /** Parallel independent keys; requires trusted advisory-lock privileges. */
    case PerKey;

    /** No advisory locks. Serialize operations on the durable clock row. */
    case ExclusiveClock;
}
