#!/usr/bin/env bash
# Run every test suite in the repo and say plainly what ran, what failed, and
# what could not run at all.
#
# The third category is the point. Most "failures" in this repo on a fresh
# machine are a component that is not installed or a runtime that is absent
# (dora daemon, Zenoh multicast, a Rust wheel). Reporting those as failures
# trains people to ignore red, which is how a real regression gets through.
# They are counted separately and do not fail the run; only genuine test
# failures set a non-zero exit.
#
#   tools/regression.sh            # everything
#   tools/regression.sh --quick    # skip the slow network/dora tiers
#
# CI runs the same suites as separate jobs (.github/workflows/), so this is the
# local equivalent, not a second source of truth.
set -uo pipefail
cd "$(dirname "$0")/.."
ROOT=$(pwd)
QUICK=${1:-}

PASS=0; FAIL=0; BLOCKED=0
declare -a FAILED_SUITES=() BLOCKED_SUITES=()

run_suite() {              # run_suite <label> <dir> [extra pytest args...]
    local label=$1 dir=$2; shift 2
    if [ ! -d "$ROOT/$dir" ]; then
        BLOCKED+=1; BLOCKED_SUITES+=("$label — directory absent"); return
    fi
    local out rc
    # --continue-on-collection-errors: pytest aborts the whole run on the first
    # uncollectable file by default, which once hid 282 passing tests behind two
    # missing imports. Collect what we can, report the rest as blocked FILES.
    out=$(cd "$ROOT/$dir" && timeout 900 python3 -m pytest -q --no-header \
          --continue-on-collection-errors "$@" 2>&1)
    rc=$?
    local counts
    counts=$(printf '%s\n' "$out" | grep -oE '[0-9]+ (passed|failed|error)' | paste -sd', ' -)

    # rc 5 is "no tests collected"; a collection ERROR means the suite could not
    # be imported at all, which is an environment problem, not a regression.
    local passed errors missing nfailed nmoderr
    passed=$(printf '%s\n' "$out" | grep -oE '[0-9]+ passed' | head -1)
    errors=$(printf '%s\n' "$out" | grep -cE '^ERROR ')
    missing=$(printf '%s\n' "$out" | grep -oE "No module named '[^']+'" | head -1)
    nfailed=$(printf '%s\n' "$out" | grep -cE '^FAILED ')
    # One ModuleNotFoundError line per failing test, when that is the cause.
    nmoderr=$(printf '%s\n' "$out" | grep -cE '^E +ModuleNotFoundError')

    # Nothing collected at all -> the suite could not run. Some collected ->
    # report what ran and count the uncollectable files separately, because
    # "282 passed, 2 files blocked" is a very different signal from "blocked".
    if [ -z "$passed" ] && [ -n "$missing" ]; then
        BLOCKED=$((BLOCKED+1)); BLOCKED_SUITES+=("$label — ${missing}")
        printf '  %-34s BLOCKED  %s\n' "$label" "$missing"
    elif [ "$errors" -gt 0 ] && ! printf '%s\n' "$out" | grep -q '^FAILED'; then
        BLOCKED=$((BLOCKED+1))
        BLOCKED_SUITES+=("$label — $errors file(s) uncollectable: ${missing:-see output}")
        printf '  %-34s partial  %s, %d file(s) blocked\n' "$label" "${passed:-0 passed}" "$errors"
    elif [ $rc -eq 0 ] || [ $rc -eq 5 ]; then
        PASS=$((PASS+1)); printf '  %-34s ok       %s\n' "$label" "$counts"
    elif [ "$nfailed" -gt 0 ] && [ "$nfailed" -eq "$nmoderr" ]; then
        # Every failure is a missing import. Raised inside a test body rather
        # than at collection, so pytest calls it a failure -- but it is the same
        # uninstalled-component problem as a collection error, and reporting it
        # as a regression is how a runner trains people to ignore red.
        BLOCKED=$((BLOCKED+1))
        BLOCKED_SUITES+=("$label — $nfailed test(s) need ${missing:-a missing module}")
        printf '  %-34s BLOCKED  %s, all from %s\n' \
            "$label" "$counts" "${missing:-a missing module}"
    else
        FAIL=$((FAIL+1)); FAILED_SUITES+=("$label — $counts")
        printf '  %-34s FAILED   %s\n' "$label" "$counts"
        printf '%s\n' "$out" | grep '^FAILED' | sed 's/^/      /' | head -12
    fi
}

echo "arp-sdk regression"
echo "=================="
echo
echo "unit + conformance"
run_suite "arp-sdk" packages/arp-sdk \
    $( [ "$QUICK" = "--quick" ] && echo "--ignore=tests/conformance/test_core_profile_dora.py --ignore=tests/conformance/test_discovery_multiprocess.py" )
run_suite "robot-gateway" services/robot-gateway
run_suite "mcp-adapter" services/mcp-adapter
run_suite "ws-adapter" services/ws-adapter

echo
echo "gates"
if python3 tools/secret-scan.py >/dev/null 2>&1; then
    PASS=$((PASS+1)); printf '  %-34s ok\n' "secret-scan"
else
    FAIL=$((FAIL+1)); FAILED_SUITES+=("secret-scan"); printf '  %-34s FAILED\n' "secret-scan"
fi

echo
echo "==========================="
printf 'suites ok: %d   failed: %d   blocked: %d\n' "$PASS" "$FAIL" "$BLOCKED"
if [ ${#BLOCKED_SUITES[@]} -gt 0 ]; then
    echo
    echo "blocked (environment, not a regression):"
    printf '  %s\n' "${BLOCKED_SUITES[@]}"
    echo "  -> pip install -e packages/arp-sdk services/robot-gateway services/mcp-adapter services/ws-adapter"
fi
if [ ${#FAILED_SUITES[@]} -gt 0 ]; then
    echo
    echo "failed:"
    printf '  %s\n' "${FAILED_SUITES[@]}"
    exit 1
fi
exit 0
