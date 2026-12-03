#!/usr/bin/env bash
# Measures how long metadata operations on a read-write mount take while a group ends with a long
# store sync (DESIGN-DURABILITY-003). Run as root, after `slow-disk/setup.sh --write-ms 50 --wbps
# 20000000`; the mount, the writer and the prober run as the given user. The bandwidth cap matters:
# dm-delay delays each request, but runs them in parallel, so without the cap a sync of 200 MiB
# takes well under a second.
#
#   wsl.exe -d Debian -u root -- performance/scripts/power-loss/measure-mount-latency.sh \
#     --user <name> [--mb N] [--dfs PATH]
#
# A writer copies one file of N MiB (default 200) into the mount and then waits, so that the group
# ends by the idle bound with one long sync. A prober runs every 50 ms a lookup of a new name, a
# mkdir and a directory listing on the mount, and logs the latency of each. A monitor logs every
# 50 ms the sectors written to the slow device, which marks the write windows. --dfs measures
# another build of dfs.
#
# Prints the write windows and the slowest operations inside and outside them. The raw logs are in
# .local/power-loss/latency/.
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
# shellcheck source=common.sh
. "$here/common.sh"

user=""; mb=200
while [ $# -gt 0 ]; do
  case "$1" in
    --user) user="$2"; shift 2 ;;
    --mb) mb="$2"; shift 2 ;;
    --dfs) dfs="$2"; shift 2 ;;
    *) die "unknown option: $1" ;;
  esac
done
[ -n "$user" ] || die "--user <name> is required"
require_root
slow="$root/.local/slow-disk/mnt"
mountpoint -q "$slow" || die "no slow device at $slow: run slow-disk/setup.sh first"
dm="dm-$(dmsetup info -c --noheadings -o minor dfs-slow | tr -d ' ')"
[ -r "/sys/block/$dm/stat" ] || die "no statistics for $dm"

out="$state/latency"
lat_mnt="$state/fuse-latency"
repo="$slow/repo-latency"
mkdir -p "$out" "$state"
chown "$user": "$out" "$state" "$slow"
rm -f "$out"/*.log
source_file="$state/latency-source-$mb.bin"
if [ ! -f "$source_file" ]; then
  as_user bash -c "openssl enc -aes-128-ctr -nosalt -K 00000000000000000000000000000004 -iv 0 \
    < /dev/zero 2> /dev/null | head -c $((mb * 1024 * 1024)) > '$source_file'"
fi

cleanup() {
  [ -n "${prober_pid:-}" ] && kill "$prober_pid" 2> /dev/null
  [ -n "${monitor_pid:-}" ] && kill "$monitor_pid" 2> /dev/null
  if findmnt -n "$lat_mnt" > /dev/null 2>&1; then umount -l "$lat_mnt" || true; fi
  true
}
trap cleanup EXIT

rm -rf "$repo"
as_user "$dfs" create-repo --repository "$repo" > /dev/null
as_user mkdir -p "$lat_mnt"
# The mount runs in the cgroup of the slow device, if setup.sh made one, so that its bandwidth cap
# applies to the writes of the mount.
(
  if [ -d /sys/fs/cgroup/dfs-slow ]; then echo "$BASHPID" > /sys/fs/cgroup/dfs-slow/cgroup.procs; fi
  exec_as_user "$dfs" mount --repository "$repo" --read-write "$lat_mnt"
) > "$out/mount.log" 2>&1 &
mount_pid=$!
for _ in $(seq 1 100); do
  as_user mountpoint -q "$lat_mnt" && break
  sleep 0.1
done
as_user mountpoint -q "$lat_mnt" || die "the mount did not come up, see $out/mount.log"
as_user mkdir "$lat_mnt/probe"
# The monitor: time in microseconds, and the sectors written so far (field 7 of the block device
# statistics). Writes in flight (field 9) do not show the waiting: the bandwidth cap of the cgroup
# holds the requests back before they reach the device.
(
  while true; do
    read -r -a fields < "/sys/block/$dm/stat"
    echo "${EPOCHREALTIME/./} ${fields[6]}"
    sleep 0.05
  done
) > "$out/monitor.log" &
monitor_pid=$!

# The prober: start time and the latency of each operation, all in microseconds. exec_as_user keeps
# its pid, so that kill below reaches the loop itself.
(exec_as_user bash -c '
  dir="$1"; i=0
  while true; do
    i=$((i + 1))
    t0=${EPOCHREALTIME/./}
    stat "$dir/missing-$i" > /dev/null 2>&1 || true
    t1=${EPOCHREALTIME/./}
    mkdir "$dir/d$i"
    t2=${EPOCHREALTIME/./}
    ls "$dir" > /dev/null
    t3=${EPOCHREALTIME/./}
    echo "$t0 $((t1 - t0)) $((t2 - t1)) $((t3 - t2))"
    sleep 0.05
  done
' prober "$lat_mnt/probe") > "$out/prober.log" 2> "$out/prober.err" &
prober_pid=$!

# The writer: a quiet start, one burst, then long enough for the idle bound and the sync.
sleep 3
as_user cp "$source_file" "$lat_mnt/big.bin"
echo "copied $mb MiB at $(date +%T)"
sleep 30
kill "$prober_pid" "$monitor_pid" 2> /dev/null || true
wait "$prober_pid" "$monitor_pid" 2> /dev/null || true
prober_pid=""; monitor_pid=""
as_user fusermount3 -u "$lat_mnt"
wait "$mount_pid" || true

# Write windows: runs of monitor samples in which the device wrote, closed by the first sample in
# which it did not. They hold the store sync, and also the writeback during the copy.
awk '
  NR > 1 && $2 > prev && start == "" { start = t }
  NR > 1 && $2 == prev && start != "" { print start, $1; start = "" }
  { prev = $2; t = $1 }
  END { if (start != "") print start, $1 }
' "$out/monitor.log" > "$out/windows.log"
echo "write windows (s): $(awk '{ printf "%.1f ", ($2 - $1) / 1e6 }' "$out/windows.log")"
awk '
  NR == FNR { ws[NR] = $1; we[NR] = $2; n = NR; next }
  {
    inside = 0
    for (k = 1; k <= n; k++) if ($1 < we[k] && $1 + $2 + $3 + $4 > ws[k]) inside = 1
    for (op = 2; op <= 4; op++) {
      if (inside) { if ($op > max_in[op]) max_in[op] = $op }
      else if ($op > max_out[op]) max_out[op] = $op
    }
    probes++; if (inside) probes_in++
  }
  END {
    split("x lookup mkdir ls", name)
    printf "probes: %d, inside write windows: %d\n", probes, probes_in
    for (op = 2; op <= 4; op++)
      printf "%-6s max inside: %7.1f ms, max outside: %7.1f ms\n", name[op],
        max_in[op] / 1000, max_out[op] / 1000
  }
' "$out/windows.log" "$out/prober.log"
