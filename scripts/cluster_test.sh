#!/usr/bin/env bash
# Failure tests against the Docker Compose cluster: each process in its own
# container, failures made by killing, pausing and restarting containers.
#
#   scripts/cluster_test.sh            # builds, starts, tests, then `down`
#   KEEP=1 scripts/cluster_test.sh     # leave the cluster running afterwards
#
# Like the e2e tests, it waits for conditions with a timeout and never asserts
# how long something took; it only prints the times it saw.
set -euo pipefail
cd "$(dirname "$0")/.."

dc() { docker compose "$@"; }
client() { dc exec -T scheduler ds_client "$@"; }
now() { python3 -c 'import time; print(time.time())'; }
since() { python3 -c "import time; print(f'{time.time() - $1:.1f}s')"; }
fail() { echo "FAIL: $*" >&2; dc logs --tail=30 >&2; exit 1; }
pass() { echo "  ok: $*"; }

# Waits up to $1 seconds for the command after it to succeed.
wait_for() {
  local timeout=$1; shift
  local end=$(( $(date +%s) + timeout ))
  until "$@" >/dev/null 2>&1; do
    [ "$(date +%s)" -lt "$end" ] || return 1
    sleep 0.2
  done
}

# Registrations since the scheduler last started (a restarted container keeps
# its old logs).
registrations() {
  dc logs --no-log-prefix scheduler 2>/dev/null |
    awk '/listening on port/ { n = 0 } /registered at/ { n++ } END { print n + 0 }'
}
registrations_at_least() { [ "$(registrations)" -ge "$1" ]; }
submit() { client submit "$@" | sed -n 's/^submitted job //p'; }
status() { client status --job="$1"; }
state_is() { status "$1" | grep -q ": $2"; }
worker_of() { status "$1" | sed -n 's/.* on \(worker-[0-9]*\) .*/\1/p'; }
moved_off() { local w; w=$(worker_of "$1"); [ -n "$w" ] && [ "$w" != "$2" ]; }
succeeded_after_one_loss() {
  client status --job="$1" --wait >/dev/null 2>&1
  status "$1" | grep -q "SUCCEEDED.*worker losses 1"
}
cleanup() { [ "${KEEP:-0}" = 1 ] || dc down --timeout 1 >/dev/null 2>&1; }
trap cleanup EXIT

echo "== starting the cluster"
dc down --timeout 1 >/dev/null 2>&1 || true
dc build --quiet
dc up -d --quiet-pull 2>/dev/null
wait_for 30 registrations_at_least 3 || fail "3 workers did not register"
pass "scheduler up, 3 workers registered"

echo "== every job type runs"
for job in "sleep 300" "matrix-multiply n=128,seed=1" "sort n=200000,seed=1" \
           "monte-carlo samples=1000000,seed=1"; do
  set -- $job
  out=$(client submit --type="$1" --params="$2" --cores=2 --wait) || fail "$1: $out"
  pass "$(echo "$out" | tail -1)"
done

echo "== a worker crashes mid-job (docker compose kill)"
id=$(submit --type=sleep --params=4000 --cores=2)
wait_for 10 state_is "$id" RUNNING || fail "job $id never ran"
victim=$(worker_of "$id")
t0=$(now)
dc kill "$victim" >/dev/null 2>&1
pass "killed $victim while it ran job $id"
wait_for 20 moved_off "$id" "$victim" || fail "job $id was not moved off $victim"
pass "job moved to $(worker_of "$id") after $(since "$t0") (lease is 5s)"
succeeded_after_one_loss "$id" || fail "$(status "$id")"
pass "job $id SUCCEEDED with 1 worker loss, $(since "$t0") after the kill"
before=$(registrations)
dc start "$victim" >/dev/null 2>&1
wait_for 20 registrations_at_least $((before + 1)) || fail "$victim did not come back"
pass "$victim restarted and registered again"

echo "== a worker freezes, then wakes up (docker compose pause)"
id=$(submit --type=sleep --params=4000 --cores=2)
wait_for 10 state_is "$id" RUNNING || fail "job $id never ran"
victim=$(worker_of "$id")
before=$(registrations)
t0=$(now)
dc pause "$victim" >/dev/null 2>&1
pass "paused $victim while it ran job $id"
wait_for 20 moved_off "$id" "$victim" || fail "job $id was not moved off $victim"
pass "job moved to $(worker_of "$id") after $(since "$t0")"
since_pause=$(date -u +%Y-%m-%dT%H:%M:%SZ)
dc unpause "$victim" >/dev/null 2>&1
wait_for 20 registrations_at_least $((before + 1)) || fail "$victim did not re-register"
pass "$victim woke up, was told it was forgotten, and registered again"
# Its copy of the job either is cancelled, or finishes during the wake-up and
# its report is refused as stale. Either way only one result counts.
stale_copy_dropped() {
  dc logs --no-log-prefix --since "$since_pause" "$victim" 2>/dev/null |
    grep -Eo "cancelled [1-9][0-9]* jobs?|result for job $1 .* was discarded" | head -1
}
wait_for 10 eval '[ -n "$(stale_copy_dropped '"$id"')" ]' \
  || fail "$victim neither cancelled its copy of job $id nor had its result refused"
pass "$victim's stale copy did not count: $(stale_copy_dropped "$id")"
succeeded_after_one_loss "$id" || fail "$(status "$id")"
pass "job $id SUCCEEDED once, with 1 worker loss"

echo "== the scheduler restarts (state is in memory, so jobs are lost)"
id=$(submit --type=sleep --params=3000 --cores=2)
wait_for 10 state_is "$id" RUNNING || fail "job $id never ran"
dc restart --timeout 1 scheduler >/dev/null 2>&1
wait_for 20 eval '[ "$(dc logs scheduler | grep -c "listening on port")" -ge 2 ]' \
  || fail "the scheduler did not restart"
wait_for 20 registrations_at_least 3 || fail "workers did not register with the new scheduler"
pass "all 3 workers registered with the new scheduler"
if status "$id" >/dev/null 2>&1; then fail "old job $id still known"; fi
pass "old job $id is unknown to the new scheduler (known limitation)"
out=$(client submit --type=sleep --params=200 --wait) || fail "$out"
pass "new jobs run: $(echo "$out" | tail -1)"

echo "all cluster tests passed"
