#!/usr/bin/env bash
# Drive the persistence contract suites of the repositories the Postgres backend implements
# against a live test Postgres. Needs HERMES_TEST_POSTGRES_URL (a throwaway local database;
# without it the `postgres` backend does not register and nothing runs against it).
#
# Collected: tests/contracts/{core,conversation,authority,housekeeping}, the top-level
# test_*_contract.py, and the routing/transport files of tests/contracts/gateway (the only
# coverage of the routing repository). Not collected: tests/contracts/gateway/test_hosted_room*
# and tests/contracts/workers/, which exercise repositories (hosted rooms, worker executions)
# this backend does not implement; collecting them raises AttributeError instead of skipping.
#
# Usage: scripts/ci/run_postgres_contracts.sh [extra run_tests.sh flags]
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$REPO_ROOT"

if [ -z "${HERMES_TEST_POSTGRES_URL:-}" ]; then
  echo "error: HERMES_TEST_POSTGRES_URL is not set; the postgres contract backend would not register" >&2
  exit 2
fi

GATEWAY_FILES=()
for _file in tests/contracts/gateway/test_*.py; do
  case "$(basename "$_file")" in test_hosted_room*) ;; *) GATEWAY_FILES+=("$_file") ;; esac
done

# The implemented-repo set still parametrizes a few cases that the Postgres backend cannot satisfy by design
# (absent hosted_rooms*/worker_executions, injectable_failpoints=False, reference-parity seams). They are deselected
# by exact node id in the tests/contracts/_postgres_deselect.py plugin, enumerated with their bucket and reason there;
# no contract test file is edited. The plugin is postgres-scoped (only [postgres] node ids) and loaded only here.
exec scripts/run_tests.sh \
  tests/contracts/core \
  tests/contracts/conversation \
  tests/contracts/authority \
  tests/contracts/housekeeping \
  tests/contracts/test_*_contract.py \
  "${GATEWAY_FILES[@]}" \
  -p tests.contracts._postgres_deselect \
  "$@"
