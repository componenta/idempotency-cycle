# Advisory-lock trust boundary (PostgreSQL 16–18)

The per-key concurrency profile uses transaction-scoped PostgreSQL advisory locks.
They are scoped to a database, not to an application schema. A schema prefix
prevents accidental overlap between normal adapters, but is not a security
boundary. An unrelated role that can acquire the same advisory lock can delay a
key operation. It cannot grant ownership or cause a duplicate execution.

Use a separate database with trusted roles for per-key mode. Where arbitrary
advisory lock access cannot be restricted, configure every idempotency worker
with ConcurrencyMode::ExclusiveClock. That mode uses only table/row locks and
does not call advisory lock functions. Ordinary table privileges and dedicated
schema ownership are still required. Do not mix in legacy workers that acquire
advisory locks after locking the clock: drain them before deploying the new order.

## Optional database-wide hardening

The following example is for a DBA of a dedicated database, not an automatic
adapter migration. It removes implicit PUBLIC access to every built-in advisory
lock acquisition overload, then grants only the required transaction-scoped
bigint overload to a trusted runtime role. Review other applications first.
It does not revoke explicit or inherited grants to other roles and cannot
restrict database superusers or owners of those functions. Audit those grants
and role memberships separately. Repeat in each relevant database.

```sql
BEGIN;
REVOKE EXECUTE ON FUNCTION
    pg_catalog.pg_advisory_lock(bigint),
    pg_catalog.pg_advisory_lock(integer, integer),
    pg_catalog.pg_advisory_lock_shared(bigint),
    pg_catalog.pg_advisory_lock_shared(integer, integer),
    pg_catalog.pg_advisory_xact_lock(bigint),
    pg_catalog.pg_advisory_xact_lock(integer, integer),
    pg_catalog.pg_advisory_xact_lock_shared(bigint),
    pg_catalog.pg_advisory_xact_lock_shared(integer, integer),
    pg_catalog.pg_try_advisory_lock(bigint),
    pg_catalog.pg_try_advisory_lock(integer, integer),
    pg_catalog.pg_try_advisory_lock_shared(bigint),
    pg_catalog.pg_try_advisory_lock_shared(integer, integer),
    pg_catalog.pg_try_advisory_xact_lock(bigint),
    pg_catalog.pg_try_advisory_xact_lock(integer, integer),
    pg_catalog.pg_try_advisory_xact_lock_shared(bigint),
    pg_catalog.pg_try_advisory_xact_lock_shared(integer, integer)
FROM PUBLIC;
-- Replace with the actual restricted application role.
GRANT EXECUTE ON FUNCTION pg_catalog.pg_advisory_xact_lock(bigint)
TO idempotency_runtime;
COMMIT;
```

Verify effective privileges, not merely the explicit ACL entries, for each
untrusted role using has_function_privilege. Existing session-held locks are not
released by a privilege change; terminate or drain those sessions where
appropriate. Use statement and lock timeouts as defense in depth, not as the
primary trust boundary.
