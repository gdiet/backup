#!/usr/bin/env bash
# The power-loss loop. Run as root after prepare.sh; the workload and the checks run as the user.
#
#   wsl.exe -d Debian -u root -- performance/scripts/power-loss/run.sh --user <name> \
#     --iterations N [--workload ingest|mount|both] [--seed S] [--trace] [--sync-delay MS]
#
# Each iteration starts a workload on a fresh copy of the template image, cuts the power at a random
# moment (dm-flakey drops every write from then on), remounts the file system as it was on the
# device at that moment, and runs check.sh on it. Four calibration runs per workload come first.
# They run without a power loss and check that check.sh passes on an undisturbed state. The median
# duration of the last three, with warm caches, is the duration that the random moment is drawn
# from.
#
# --trace runs every `dfs ingest` under strace, which records its syncs. phase.awk derives from
# them the phase of a session that a power loss cut. Without it, the phase of `ingest` is only
# `session` or a phase between sessions. --sync-delay MS implies --trace and holds every sync of
# `dfs ingest` for MS milliseconds before it starts and after it returns. The phases around a sync
# then last long enough for random moments to hit them often.
#
# Results go to .local/power-loss/results.tsv, one line per iteration, and the output of each
# iteration to logs/, which holds only the last run. The image of a failed iteration is kept as
# failed-<n>.img, at most 3. It holds the state after the check, which can have changed it, for
# example by marking damage. The metadata as the power loss left it is kept next to it as
# failed-<n>.meta-before, together with the events and the trace of the workload.
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
# shellcheck source=common.sh
. "$here/common.sh"

user=""; iterations=""; workload=both; seed=1; trace=false; sync_delay_ms=0
while [ $# -gt 0 ]; do
  case "$1" in
    --user) user="$2"; shift 2 ;;
    --iterations) iterations="$2"; shift 2 ;;
    --workload) workload="$2"; shift 2 ;;
    --seed) seed="$2"; shift 2 ;;
    --trace) trace=true; shift ;;
    --sync-delay) sync_delay_ms="$2"; trace=true; shift 2 ;;
    *) die "unknown option: $1" ;;
  esac
done
[ -n "$user" ] || die "--user <name> is required"
[ -n "$iterations" ] || die "--iterations N is required"
case "$workload" in ingest | mount | both) ;; *) die "unknown workload: $workload" ;; esac
[[ "$sync_delay_ms" =~ ^[0-9]+$ ]] || die "--sync-delay needs a number of milliseconds"
require_root
[ -f "$state/template.img" ] || die "no template image: run prepare.sh first"
if $trace; then command -v strace > /dev/null || die "--trace needs strace"; fi
trap detach EXIT

logs="$state/logs"
mkdir -p "$logs"
chown "$user": "$logs"
rm -f "$logs"/*.log
results="$state/results.tsv"
header="$(printf 'iteration\tworkload\tseed\tsync_delay_ms\tdelay_ms\tduration_ms\tfinished')"
header="$(printf '%s\tphase\tresult' "$header")"
# A results file of an older layout is kept under another name.
if [ -f "$results" ] && [ "$(head -n 1 "$results")" != "$header" ]; then
  mv "$results" "$results.$(date +%Y%m%d-%H%M%S)"
fi
[ -f "$results" ] || echo "$header" > "$results"
image="$state/iteration.img"
events="$state/events.txt"
trace_file="$state/trace.txt"
RANDOM="$seed"

now_ms() { date +%s%3N; }

# Starts the workload $1 as the user on a fresh copy of the template, in a session of its own, so
# that one kill reaches every process of it. Its output goes to $2. Sets workload_pid and
# started_ms, the moment the workload started.
start_workload() {
  cp --sparse=always "$state/template.img" "$image"
  # Otherwise the first flush of the workload would also write the copy back, which makes the
  # duration of a workload vary by seconds.
  sync "$image"
  rm -f "$state/committed.txt" "$events" "$trace_file"
  attach "$image"
  local env=(env)
  if $trace; then
    env+=("DFS_POWER_LOSS_TRACE=$trace_file" "DFS_POWER_LOSS_SYNC_DELAY_MS=$sync_delay_ms")
  fi
  started_ms=$(now_ms)
  case "$1" in
    ingest) ( exec_as_user "${env[@]}" setsid "$here/workload.sh" ingest "$mnt/repo" \
      "$state/src/b" "$state/committed.txt" ) > "$2" 2>&1 & ;;
    mount) ( exec_as_user "${env[@]}" setsid "$here/workload.sh" mount "$mnt/repo" \
      "$state/src/b" "$state/committed.txt" "$fuse_mnt" ) > "$2" 2>&1 & ;;
  esac
  workload_pid=$!
}

# Runs check.sh for the workload $2 on the mounted repository; its output goes to $1.
check() {
  as_user "$here/check.sh" "$mnt/repo" "$state" "$2" >> "$1" 2>&1
}

# The phase of the workload that a power loss at $1 ms cut. strace runs in a process group of its
# own and ends shortly after the workload. Its trace is complete once no strace of the user runs.
phase() {
  for _ in $(seq 1 100); do
    pgrep -u "$user" -x strace > /dev/null || break
    sleep 0.1
  done
  # A power loss right after the start can come before the workload wrote its first event.
  [ -f "$events" ] || { echo startup; return; }
  local files=("$events")
  [ -f "$trace_file" ] && files+=("$trace_file")
  awk -v loss="$1" -f "$here/phase.awk" "${files[@]}"
}

# Detaches, and keeps the image, the metadata copy of check.sh, the events and the trace of a failed
# iteration $1 if fewer than 3 are kept.
finish_image() {
  detach
  if [ "$2" = fail ] && [ "$(find "$state" -maxdepth 1 -name 'failed-*.img' | wc -l)" -lt 3 ]; then
    mv "$image" "$state/failed-$1.img"
    rm -rf "$state/failed-$1.meta-before"
    if [ -d "$state/work/meta-before" ]; then
      mv "$state/work/meta-before" "$state/failed-$1.meta-before"
      cp "$events" "$state/failed-$1.meta-before/" 2> /dev/null || true
      cp "$trace_file" "$state/failed-$1.meta-before/" 2> /dev/null || true
    fi
  else
    rm -f "$image"
  fi
}

modes=()
case "$workload" in
  both) modes=(ingest mount) ;;
  *) modes=("$workload") ;;
esac

declare -A duration
for mode in "${modes[@]}"; do
  warm=()
  for run in cold warm-1 warm-2 warm-3; do
    log="$logs/calibration-$mode-$run.log"
    start_workload "$mode" "$log"
    wait "$workload_pid" || die "the calibration run of $mode failed, see $log"
    took=$(( $(now_ms) - started_ms ))
    [ "$run" = cold ] || warm+=("$took")
    # Remount, as after a power loss, so that the check sees what reached the device.
    umount "$mnt"
    mount -o "$ext4_opts" "/dev/mapper/$flakey" "$mnt"
    if check "$log" "$mode"; then result=pass; else result=fail; fi
    printf 'calibration-%s\t%s\t%s\t%s\t-\t%s\t-\t-\t%s\n' "$run" "$mode" "$seed" \
      "$sync_delay_ms" "$took" "$result" >> "$results"
    finish_image "calibration-$mode-$run" "$result"
    [ "$result" = pass ] || die "check.sh fails without a power loss, see $log"
    echo "calibration $mode ($run): $took ms, check passes"
  done
  # The duration of a workload varies by a second or more from run to run. The median of the warm
  # runs is the duration that the delays are drawn from.
  duration[$mode]=$(printf '%s\n' "${warm[@]}" | sort -n | sed -n 2p)
  echo "calibration $mode: delays up to ${duration[$mode]} ms"
done

passed=0; failed=0
for n in $(seq 1 "$iterations"); do
  mode="${modes[$(( (n - 1) % ${#modes[@]} ))]}"
  log="$logs/iteration-$n.log"
  delay_ms=$(( (RANDOM * 32768 + RANDOM) % ${duration[$mode]} ))
  start_workload "$mode" "$log"
  sleep "$(printf '%d.%03d' $((delay_ms / 1000)) $((delay_ms % 1000)))"
  if kill -0 "$workload_pid" 2> /dev/null; then finished=no; else finished=yes; fi
  # The power loss. The workload stops first, so that its list of committed files is the list at
  # the moment of the power loss: switching the table takes long enough for a session to end in
  # between, and that end would never reach the device. Then writes stop reaching the device, and
  # every process of the workload dies.
  loss_ms=$(now_ms)
  kill -STOP -- "-$workload_pid" 2> /dev/null || true
  cp "$state/committed.txt" "$state/committed.at-loss" 2> /dev/null \
    || : > "$state/committed.at-loss"
  drop_writes
  kill -KILL -- "-$workload_pid" 2> /dev/null || true
  wait "$workload_pid" 2> /dev/null || true
  mv "$state/committed.at-loss" "$state/committed.txt"
  unmount_fuse
  unmount_after_loss || die "iteration $n: the file system stays busy after the power loss"
  allow_writes
  mount -o "$ext4_opts" "/dev/mapper/$flakey" "$mnt"
  echo "--- check after a power loss at $delay_ms ms ---" >> "$log"
  if check "$log" "$mode"; then
    result=pass; passed=$((passed + 1))
  else
    result=fail; failed=$((failed + 1))
  fi
  cut_phase="$(phase "$loss_ms")"
  printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$n" "$mode" "$seed" "$sync_delay_ms" \
    "$delay_ms" "${duration[$mode]}" "$finished" "$cut_phase" "$result" >> "$results"
  finish_image "$n" "$result"
  echo "iteration $n/$iterations ($mode, power loss at $delay_ms ms, $cut_phase): $result"
done
echo "passed: $passed, failed: $failed"
[ "$failed" -eq 0 ]
