#!/usr/bin/env bash
set -euo pipefail

# Deliberately crash only the isolated PostgreSQL 16 service of this CI job.
[[ "${GITHUB_ACTIONS:-}" == true ]]
: "${RUNNER_TEMP:?Missing GitHub Actions runner temp directory}"
: "${IDEMPOTENCY_CRASH_CONTAINER:?Missing isolated PostgreSQL service ID}"
container="$IDEMPOTENCY_CRASH_CONTAINER"
[[ "$container" =~ ^[0-9a-f]{64}$ ]]
[[ "$(docker inspect --format '{{.Config.Image}}' "$container")" == postgres:16 ]]
[[ "$(docker inspect --format '{{.State.Running}}' "$container")" == true ]]
[[ "${IDEMPOTENCY_TEST_DSN:-}" == 'pgsql:host=127.0.0.1;port=5432;dbname=idempotency_test;connect_timeout=3' ]]
[[ "${IDEMPOTENCY_TEST_USER:-}" == idempotency_test ]]

umask 077
tmp="$(mktemp -d "$RUNNER_TEMP/idempotency-crash.XXXXXX")"
trap 'rm -rf -- "$tmp"' EXIT
export IDEMPOTENCY_CRASH_TEST=1

php -d zend.exception_ignore_args=1 tests/Support/crash-durability.php prepare "$tmp/state.json"
docker kill --signal=KILL "$container" >/dev/null
[[ "$(docker inspect --format '{{.State.ExitCode}}' "$container")" == 137 ]]
echo 'Confirmed abrupt PostgreSQL container termination (SIGKILL).'
docker start "$container" >/dev/null

for ((attempt = 0; attempt < 30; ++attempt)); do
    if docker exec "$container" pg_isready -h 127.0.0.1 -U idempotency_test -d idempotency_test >/dev/null 2>&1; then
        php -d zend.exception_ignore_args=1 tests/Support/crash-durability.php verify "$tmp/state.json"
        exit 0
    fi
    sleep 1
done

echo 'PostgreSQL did not become ready after the crash.' >&2
exit 1
