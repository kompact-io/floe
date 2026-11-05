#!/usr/bin/env bash
# Acceptance check for the reorg fix: floe must survive a real preprod
# reorg, handling it as a rollback rather than dying.
#
# Replaces repro-catchup-boundary.sh, whose premise was wrong. That script
# parked a fixture DB just short of the k+margin boundary on the theory
# that crossing it caused a stall. It didn't: amaru's chain-sync initiator
# resolves every rollback target through a `ChainStore` and treats a miss
# as fatal, and floe used to hand it a store seeded with a single header.
# The boundary only mattered as the moment the clock started, because
# entering the volatile phase is the first time floe is exposed to a reorg
# at all. See plan-fix-rollbacks.md.
#
# What this asserts, against whatever is actually deployed:
#
#   floe_rolled_back_total increments   while   NRestarts stays flat
#
# Before the fix those two moved together -- every reorg killed chain-sync,
# the process exited 1, and systemd restarted it (364 times, 2-5/hour).
# Afterwards the rollback counter should climb on its own.
#
# Usage:
#   scripts/repro-reorg-rollback.sh [--watch-secs N]
#
# Config (env vars, all optional):
#   FLOE_TEST_HOST     default: 185.42.223.27
#   FLOE_TEST_SSH_KEY  default: <repo>/.ssh/claude
#   FLOE_TEST_UNIT     default: floe.service
#   FLOE_TEST_METRICS  default: 127.0.0.1:9002   (floe's --metrics listener)
#
# Preprod reorgs arrive roughly 40x/day on mindex-test, so the default
# one-hour watch usually settles it well inside the budget. It exits as
# soon as it has an answer either way; it does not wait out the clock on
# success.
#
# This checks the *deployed* unit rather than standing up its own ad-hoc
# run: there is no fixture to go stale, and it measures the thing that
# actually matters. Deploy first, then run this.
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

HOST="${FLOE_TEST_HOST:-185.42.223.27}"
SSH_KEY="${FLOE_TEST_SSH_KEY:-$REPO_ROOT/.ssh/claude}"
UNIT="${FLOE_TEST_UNIT:-floe.service}"
METRICS="${FLOE_TEST_METRICS:-127.0.0.1:9002}"
WATCH_SECS=3600
POLL_SECS=30

while [[ $# -gt 0 ]]; do
  case "$1" in
    --watch-secs) WATCH_SECS="$2"; shift 2 ;;
    *) echo "unknown arg: $1" >&2; exit 1 ;;
  esac
done

SSH_OPTS=(-i "$SSH_KEY" -o StrictHostKeyChecking=accept-new \
  -o UserKnownHostsFile=/tmp/known_hosts_floe_repro -o ConnectTimeout=8)
ssh_remote() { ssh "${SSH_OPTS[@]}" "root@$HOST" "$@"; }

# A gauge/counter off the Prometheus text endpoint, by exact metric name.
metric() {
  ssh_remote "curl -s --max-time 5 '$METRICS/metrics'" \
    | awk -v k="$1" '$1 == k { print $2; found = 1 } END { if (!found) print "" }'
}

restarts() { ssh_remote "systemctl show -p NRestarts --value '$UNIT'"; }

# An ad-hoc drop-in means the unit is running some pinned closure rather
# than what was deployed, so a pass here would say nothing about the
# deployed build. This bit the investigation once already.
if ssh_remote "test -f /run/systemd/system/$UNIT.d/override.conf"; then
  echo "!! /run/systemd/system/$UNIT.d/override.conf exists -- the unit is running" >&2
  echo "!! an ad-hoc binary, not the deployed one. Clear it (and" >&2
  echo "!! /var/lib/floe-adhoc) and restart $UNIT before trusting this." >&2
  exit 1
fi

if [[ "$(ssh_remote "systemctl is-active '$UNIT'")" != "active" ]]; then
  echo "FAIL: $UNIT is not active" >&2
  exit 1
fi

BASE_ROLLBACKS="$(metric floe_rolled_back_total)"
BASE_RESTARTS="$(restarts)"
PHASE="$(metric floe_phase)"
DEPTH="$(metric floe_depth)"

if [[ -z "$BASE_ROLLBACKS" ]]; then
  echo "FAIL: no floe_rolled_back_total on $METRICS/metrics" >&2
  exit 1
fi

echo "==> $UNIT on $HOST"
echo "    phase=$PHASE (2 = volatile) depth=$DEPTH"
echo "    baseline: rolled_back=$BASE_ROLLBACKS restarts=$BASE_RESTARTS"

# phase 2 is Volatile -- the only phase in which a reorg can reach what
# floe has applied, so the only one where this test means anything.
if [[ "$PHASE" != "2" ]]; then
  echo "!! not in the volatile phase yet; nothing here can be exercised." >&2
  echo "!! wait for catch-up to finish (floe_depth -> 0) and retry." >&2
  exit 1
fi

echo "==> watching up to ${WATCH_SECS}s for a reorg (polling every ${POLL_SECS}s)"
DEADLINE=$(( $(date +%s) + WATCH_SECS ))

while (( $(date +%s) < DEADLINE )); do
  sleep "$POLL_SECS"

  NOW_RESTARTS="$(restarts)"
  if [[ "$NOW_RESTARTS" != "$BASE_RESTARTS" ]]; then
    echo "FAIL: $UNIT restarted ($BASE_RESTARTS -> $NOW_RESTARTS) -- the exact" >&2
    echo "      failure this fix targets. Last words:" >&2
    ssh_remote "journalctl -u '$UNIT' -n 25 --no-pager -o short-iso" >&2
    exit 1
  fi

  NOW_ROLLBACKS="$(metric floe_rolled_back_total)"
  if [[ -n "$NOW_ROLLBACKS" && "$NOW_ROLLBACKS" != "$BASE_ROLLBACKS" ]]; then
    echo "PASS: handled a rollback without restarting"
    echo "      rolled_back=$BASE_ROLLBACKS -> $NOW_ROLLBACKS, restarts still $NOW_RESTARTS"
    echo "      tip now: $(metric floe_block_no) (depth $(metric floe_depth))"
    exit 0
  fi

  echo "    $(date -u +%H:%M:%S) rolled_back=$NOW_ROLLBACKS restarts=$NOW_RESTARTS depth=$(metric floe_depth)"
done

# No reorg arrived. Not a failure -- nothing was exercised either way.
echo "INCONCLUSIVE: no rollback seen in ${WATCH_SECS}s, and no restart either."
echo "              The unit stayed up, but nothing exercised the fix."
echo "              Re-run with a longer --watch-secs."
exit 2
