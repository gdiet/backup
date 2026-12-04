#!/usr/bin/env bash
# Measures how long metadata operations on a read-write mount take while the device is busy with
# writes and while a group ends (DESIGN-DURABILITY-003). Run as root, after
# `slow-disk/setup.sh --write-ms 50 --wbps 20000000`; the mount, the writer and the prober run as
# the given user. The bandwidth cap matters:
# dm-delay delays each request, but runs them in parallel, so without the cap a sync of 200 MiB
# takes well under a second.
#
#   wsl.exe -d Debian -u root -- performance/scripts/power-loss/measure-mount-latency.sh \
#     --user <name> [--mb N] [--copy-after S] [--dfs PATH] [--trace]
#
# A writer copies one file of N MiB (default 200) into the mount S seconds (default 3) after the
# probes start, and then waits 30 s. The probes change the mount every 50 ms, so the group never
# reaches its idle bound: it ends by its age bound, 30 s after the first probe. A prober runs every
# 50 ms a lookup of a new name, a mkdir and a directory listing on the mount, and logs the latency
# of each. A monitor logs every 50 ms the sectors written to the slow device. --dfs measures another
# build of dfs. --trace runs the mount under strace, which logs every fsync and fdatasync with its
# file and duration, and records the requests of the slow device with blktrace.
#
# Prints the seconds in which the device was busy, and the slowest operations inside and outside
# them, and with --trace the slowest syncs. The raw logs are in .local/power-loss/latency/.
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
# shellcheck source=common.sh
. "$here/common.sh"

user=""; mb=200; copy_after=3; trace=""
while [ $# -gt 0 ]; do
  case "$1" in
    --user) user="$2"; shift 2 ;;
    --mb) mb="$2"; shift 2 ;;
    --copy-after) copy_after="$2"; shift 2 ;;
    --dfs) dfs="$2"; shift 2 ;;
    --trace) trace=1; shift ;;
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
rm -f "$out"/*.log "$out"/blktrace.*
source_file="$state/latency-source-$mb.bin"
if [ ! -f "$source_file" ]; then
  as_user bash -c "openssl enc -aes-128-ctr -nosalt -K 00000000000000000000000000000004 -iv 0 \
    < /dev/zero 2> /dev/null | head -c $((mb * 1024 * 1024)) > '$source_file'"
fi

cleanup() {
  [ -n "${prober_pid:-}" ] && kill "$prober_pid" 2> /dev/null
  [ -n "${monitor_pid:-}" ] && kill "$monitor_pid" 2> /dev/null
  [ -n "${blktrace_pid:-}" ] && kill -INT "$blktrace_pid" 2> /dev/null
  if findmnt -n "$lat_mnt" > /dev/null 2>&1; then umount -l "$lat_mnt" || true; fi
  true
}
trap cleanup EXIT

rm -rf "$repo"
as_user "$dfs" create-repo --repository "$repo" > /dev/null
as_user mkdir -p "$lat_mnt"
# The mount runs in the cgroup of the slow device, if setup.sh made one, so that its bandwidth cap
# applies to the writes of the mount.
blktrace_pid=""
if [ -n "$trace" ]; then
  mountpoint -q /sys/kernel/debug || mount -t debugfs none /sys/kernel/debug
  blktrace -d /dev/mapper/dfs-slow -D "$out" -o blktrace > /dev/null 2>&1 &
  blktrace_pid=$!
  # blkparse counts time from the start of the trace. This is that start, close enough to relate
  # the trace to the other logs.
  echo "${EPOCHREALTIME/./}" > "$out/blktrace.start"
fi
(
  if [ -d /sys/fs/cgroup/dfs-slow ]; then echo "$BASHPID" > /sys/fs/cgroup/dfs-slow/cgroup.procs; fi
  if [ -n "$trace" ]; then
    # strace runs as root and starts the mount as the user. A tracer without root makes the kernel
    # ignore the setuid bit of fusermount3, and the mount fails. --seccomp-bpf would stop the mount
    # only at the traced calls, but its filter needs `no_new_privs`, which also makes the kernel
    # ignore that setuid bit. strace therefore stops the mount at every system call.
    exec strace -f -e 'trace=fsync,fdatasync' -ttt -T -y -o "$out/strace.log" \
      -u "$user" env HOME="$(getent passwd "$user" | cut -d: -f6)" \
      PATH="/usr/local/bin:/usr/bin:/bin" "$dfs" mount --repository "$repo" --read-write "$lat_mnt"
  fi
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
# shellcheck disable=SC2016 # The single quotes are deliberate: the inner bash expands them.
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

# The writer: a quiet start, one burst, then long enough for the writes and the end of the group.
sleep "$copy_after"
as_user cp "$source_file" "$lat_mnt/big.bin"
echo "copied $mb MiB at $(date +%T)"
sleep 30
kill "$prober_pid" "$monitor_pid" 2> /dev/null || true
wait "$prober_pid" "$monitor_pid" 2> /dev/null || true
prober_pid=""; monitor_pid=""
as_user fusermount3 -u "$lat_mnt"
wait "$mount_pid" || true
if [ -n "$trace" ]; then
  kill -INT "$blktrace_pid"
  wait "$blktrace_pid" || true
  blktrace_pid=""
  blkparse -D "$out" -i blktrace -o "$out/blktrace.txt" > /dev/null
fi

# The evaluation works in whole seconds from the first monitor sample. A second in which the device
# wrote at least 5 MiB is busy: the store sync then writes at the bandwidth cap. The probes write a
# steady 2 MiB/s or so of their own (log and journal), which stays below that bound. A probe belongs
# to the second in which it started.
t0="$(head -1 "$out/monitor.log" | cut -d' ' -f1)"
awk -v t0="$t0" '
  NR == FNR {
    s = int(($1 - t0) / 1e6)
    if (FNR > 1) mib[s] += ($2 - prev) / 2048
    prev = $2
    next
  }
  {
    s = int(($1 - t0) / 1e6)
    inside = mib[s] >= 5
    for (op = 2; op <= 4; op++) {
      if (inside) { if ($op > max_in[op]) max_in[op] = $op }
      else if ($op > max_out[op]) max_out[op] = $op
    }
    probes++; if (inside) probes_in++
  }
  END {
    for (s in mib) if (mib[s] >= 5) {
      busy++
      if (first == "" || s + 0 < first) first = s + 0
      if (s + 0 > last) last = s + 0
    }
    printf "busy seconds: %d, from %d s to %d s\n", busy, first, last
    split("x lookup mkdir ls", name)
    printf "probes: %d, inside busy seconds: %d\n", probes, probes_in
    for (op = 2; op <= 4; op++)
      printf "%-6s max inside: %7.1f ms, max outside: %7.1f ms\n", name[op],
        max_in[op] / 1000, max_out[op] / 1000
  }
' "$out/monitor.log" "$out/prober.log"

# The slowest syncs: start in seconds from the first monitor sample, duration and file. A strace
# line reads `<pid> <epoch seconds> fdatasync(<fd></path>) = 0 <duration>`. A sync that overlaps
# a call of another thread is split into an `<unfinished ...>` line and a `<... fdatasync resumed>`
# line of the same pid.
if [ -n "$trace" ]; then
  echo "slowest syncs:"
  awk -v t0="$t0" '
    function report(start, duration, file) {
      gsub(/[<>]/, "", duration)
      printf "%7.2f s %8.1f ms %s\n", start - t0 / 1e6, duration * 1000, file
    }
    $3 ~ /^f(data)?sync\(/ {
      f = $3; sub(/^[^<]*</, "", f); sub(/>.*$/, "", f)
      if (/unfinished/) { file[$1] = f; start[$1] = $2 } else report($2, $NF, f)
    }
    $3 == "<..." && $4 ~ /^f(data)?sync$/ { report(start[$1], $NF, file[$1]) }
  ' "$out/strace.log" | sort -k3 -n -r | head -8
fi
