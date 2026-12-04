#!/usr/bin/env bash
# One run of the unplug test (DESIGN-DURABILITY-007 level 3): builds the template repository on the
# device, then runs a write workload that the developer interrupts by pulling the device. Runs in
# Git Bash on Windows, after prepare.sh.
#
#   performance/scripts/unplug/start.sh <drive or directory> ingest|mount
#
# The repository is <drive or directory>/dfs-unplug-repo. An existing one is deleted first.
#
# The template is a repository with /a ingested, of which every second file is deleted and
# reclaimed, so that the workload reuses freed space. Its metadata backup and the list of the files
# it keeps go to .local/unplug, where check.sh expects them.
#
# Workloads, both writing the sources b as /b:
#   ingest  one `dfs ingest` per top-level directory d0 to d3, four sessions in a row
#   mount   a read-write mount; d0 is copied in, then the script waits until its content is
#           committed, then d1 is copied in. The device is pulled during the second burst.
#
# The workload appends every file of /b to .local/unplug/committed.txt as soon as its group is
# committed: for ingest after its session ended, for mount when `dfs stats` shows the full size of
# the directory. Every step is logged with the seconds since the workload started.
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
# shellcheck source=common.sh
. "$here/common.sh"

[ $# -eq 2 ] || die "usage: start.sh <drive or directory> ingest|mount"
base="$1"; mode="$2"
case "$mode" in ingest|mount) ;; *) die "unknown workload: $mode" ;; esac
[ -d "$src/b" ] || die "no sources in $src: run prepare.sh first"
repo="$(repo_of "$base")"
committed="$ustate/committed.txt"
mnt="$ustate/mnt"
: > "$committed"

t0=$SECONDS
log() {
  echo "[$(printf '%4d' $((SECONDS - t0))) s] $*"
}

# The template. The repository has a fixed name, so that the deletion never reaches anything else.
log "template: building $repo"
if [ -e "$repo" ]; then rm -rf -- "$repo"; fi
"$dfs" create-repo --repository "$repo" > /dev/null
"$dfs" ingest --repository "$repo" "$(win "$src/a")" / > /dev/null
mapfile -t files < <(cd "$src/a" && find . -type f | sed 's|^\./||' | sort)
: > "$ustate/a-kept.txt"
for index in "${!files[@]}"; do
  if [ $((index % 2)) -eq 0 ]; then
    "$dfs" del --repository "$repo" "/a/${files[$index]}" > /dev/null
  else
    echo "${files[$index]}" >> "$ustate/a-kept.txt"
  fi
done
"$dfs" reclaim --repository "$repo" > /dev/null
rm -rf "$ustate/backup.tmp"
mkdir "$ustate/backup.tmp"
"$dfs" db-backup --repository "$repo" "$(win "$ustate/backup.tmp")" > /dev/null
mv "$ustate/backup.tmp"/* "$ustate/template-backup.sqlite3"
rmdir "$ustate/backup.tmp"
log "template: ready, $(wc -l < "$ustate/a-kept.txt") files kept in /a"

t0=$SECONDS
log "workload $mode: start"
case "$mode" in
  ingest)
    for dir in "$src/b"/d*/; do
      sub="$(basename "$dir")"
      log "session $sub: start ($(bytes_below "$dir") bytes)"
      "$dfs" ingest --repository "$repo" "$(win "$dir")" /+b
      (cd "$src/b" && find "$sub" -type f | sort) >> "$committed"
      log "session $sub: ended, committed"
    done
    ;;
  mount)
    # The mount point must not exist on Windows. WinFSP creates it.
    if [ -d "$mnt" ]; then rmdir "$mnt"; fi
    "$dfs" mount --repository "$repo" --read-write "$(win "$mnt")" &
    mount_pid=$!
    trap 'kill "$mount_pid" 2> /dev/null || true' EXIT
    for _ in $(seq 1 100); do
      [ -d "$mnt" ] && break
      sleep 0.1
    done
    [ -d "$mnt" ] || die "the mount did not come up"
    mkdir "$mnt/b"
    for sub in d0 d1; do
      want="$(bytes_below "$src/b/$sub")"
      log "burst $sub: copy ($want bytes)"
      cp -r "$src/b/$sub" "$mnt/b/"
      log "burst $sub: copied, waiting for the commit"
      until [ "$(committed_bytes "$repo" "/b/$sub")" = "$want" ]; do
        sleep 1
      done
      (cd "$src/b" && find "$sub" -type f | sort) >> "$committed"
      log "burst $sub: committed"
    done
    # The mount ends abruptly, as after a pull. Everything it wrote is committed by now.
    kill "$mount_pid"
    wait "$mount_pid" || true
    trap - EXIT
    ;;
esac
log "workload $mode: done"
