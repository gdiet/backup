#!/usr/bin/env bash
# One run of the unplug test (DESIGN-DURABILITY-007 level 3): builds the template repository on the
# device, then runs a write workload that the developer interrupts by pulling the device. Runs in
# Git Bash on Windows, after prepare.sh.
#
#   performance/scripts/unplug/start.sh <drive or directory> ingest|mount
#     [--pull-at <moment> [--ready-at <moment>]]
#
# The repository is <drive or directory>/dfs-unplug-repo. An existing one is deleted first.
#
# --pull-at tells the developer when to pull the device: a sound and a window "PULL THE DEVICE NOW"
# at the given moment. A window "Get ready" comes before it, at the moment of --ready-at, or when
# the workload starts. A moment is start:<dir> (when the session or the burst of the directory
# starts) or end:<dir> (when it is committed), optionally followed by +<seconds>, for example
# start:d1+20 or end:d1. On a slow device, --ready-at spares the developer a long wait.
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

usage="usage: start.sh <drive or directory> ingest|mount [--pull-at <moment> [--ready-at <moment>]]"
[ $# -eq 2 ] || [ $# -eq 4 ] || [ $# -eq 6 ] || die "$usage"
base="$1"; mode="$2"; pull_event=""; pull_delay=0; ready_event=""; ready_delay=0
case "$mode" in ingest|mount) ;; *) die "unknown workload: $mode" ;; esac
# Splits the moment $1 into the variables <$2>_event and <$2>_delay.
parse_moment() {
  [[ "$1" =~ ^(start|end):(d[0-9])(\+([0-9]+))?$ ]] || die "not a moment: $1"
  printf -v "$2_event" '%s' "${BASH_REMATCH[1]}:${BASH_REMATCH[2]}"
  printf -v "$2_delay" '%s' "${BASH_REMATCH[4]:-0}"
}
if [ $# -ge 4 ]; then
  [ "$3" = "--pull-at" ] || die "$usage"
  parse_moment "$4" pull
fi
if [ $# -eq 6 ]; then
  [ "$5" = "--ready-at" ] || die "$usage"
  parse_moment "$6" ready
fi
ready_text="Get ready: pull the device when the next window says so ($pull_event+${pull_delay}s)."
[ -d "$src/b" ] || die "no sources in $src: run prepare.sh first"
repo="$(repo_of "$base")"
committed="$ustate/committed.txt"
mnt="$ustate/mnt"
trigger="$ustate/pull.now"
: > "$committed"
# check.sh needs the workload: after a mount, a committed file in /b can be empty.
echo "$mode" > "$ustate/workload"
rm -f "$trigger"
mount_pid=""; waiter_pid=""
cleanup() {
  if [ -n "$mount_pid" ]; then kill "$mount_pid" 2> /dev/null || true; fi
  if [ -n "$waiter_pid" ]; then kill "$waiter_pid" 2> /dev/null || true; fi
  rm -f "$trigger"
}
trap cleanup EXIT

t0=$SECONDS
log() {
  echo "[$(printf '%4d' $((SECONDS - t0))) s] $*"
}

# Shows a window with the text $1 on top of every other window, after a sound. Returns at once.
notify() {
  powershell.exe -NoProfile -Command "
    Add-Type -AssemblyName System.Windows.Forms
    [System.Media.SystemSounds]::Exclamation.Play()
    [void][System.Windows.Forms.MessageBox]::Show('$1', 'dfs unplug test', 'OK', 'Warning',
      'Button1', 'DefaultDesktopOnly')" > /dev/null 2>&1 &
}

# Starts a PowerShell process that waits for the trigger file and then shows the pull window.
# Starting PowerShell takes about a second, so it starts ahead of time, and the window appears
# within 0.1 s of the trigger.
start_waiter() {
  powershell.exe -NoProfile -Command "
    Add-Type -AssemblyName System.Windows.Forms
    while (-not (Test-Path '$(win "$trigger")')) { Start-Sleep -Milliseconds 100 }
    [System.Media.SystemSounds]::Hand.Play()
    [void][System.Windows.Forms.MessageBox]::Show('PULL THE DEVICE NOW', 'dfs unplug test', 'OK',
      'Error', 'Button1', 'DefaultDesktopOnly')" > /dev/null 2>&1 &
  waiter_pid=$!
}

# Triggers the pull window if $1 (start:<dir> or end:<dir>) is the moment of --pull-at, and the
# get-ready window if it is the moment of --ready-at.
moment() {
  if [ "$1" = "$ready_event" ]; then
    (sleep "$ready_delay"; notify "$ready_text"; log "get ready signalled") &
  fi
  if [ "$1" = "$pull_event" ]; then
    (sleep "$pull_delay"; touch "$trigger"; log "PULL signalled") &
  fi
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

if [ -n "$pull_event" ]; then
  start_waiter
  if [ -z "$ready_event" ]; then notify "$ready_text"; fi
fi
t0=$SECONDS
log "workload $mode: start"
case "$mode" in
  ingest)
    for dir in "$src/b"/d*/; do
      sub="$(basename "$dir")"
      log "session $sub: start ($(bytes_below "$dir") bytes)"
      moment "start:$sub"
      "$dfs" ingest --repository "$repo" "$(win "$dir")" /+b
      (cd "$src/b" && find "$sub" -type f | sort) >> "$committed"
      log "session $sub: ended, committed"
      moment "end:$sub"
    done
    ;;
  mount)
    # The mount point must not exist on Windows. WinFSP creates it.
    if [ -d "$mnt" ]; then rmdir "$mnt"; fi
    "$dfs" mount --repository "$repo" --read-write "$(win "$mnt")" &
    mount_pid=$!
    for _ in $(seq 1 100); do
      [ -d "$mnt" ] && break
      sleep 0.1
    done
    [ -d "$mnt" ] || die "the mount did not come up"
    mkdir "$mnt/b"
    for sub in d0 d1; do
      want="$(bytes_below "$src/b/$sub")"
      log "burst $sub: copy ($want bytes)"
      moment "start:$sub"
      cp -r "$src/b/$sub" "$mnt/b/"
      log "burst $sub: copied, waiting for the commit"
      until [ "$(committed_bytes "$repo" "/b/$sub")" = "$want" ]; do
        [ -d "$repo" ] || die "the repository is gone"
        sleep 1
      done
      (cd "$src/b" && find "$sub" -type f | sort) >> "$committed"
      log "burst $sub: committed"
      moment "end:$sub"
    done
    # The mount ends abruptly, as after a pull. Everything it wrote is committed by now.
    kill "$mount_pid"
    wait "$mount_pid" || true
    mount_pid=""
    ;;
esac
log "workload $mode: done"
