#!/usr/bin/env bash
# The write workload of one power-loss iteration. Runs as the normal user, never as root.
#
#   workload.sh ingest <repo> <source-dir> <committed-list>
#   workload.sh mount  <repo> <source-dir> <committed-list> <fuse-mountpoint>
#
# Both write <source-dir> as /b into the repository. `ingest` runs one `dfs ingest` per top-level
# directory of <source-dir>. `mount` copies the files into a read-write mount in three bursts with
# pauses of 10 s. The pause is longer than the idle bound of a group (5 s) plus the time the group
# needs to end, so that each burst ends in a committed group before the next one starts. Then it
# unmounts.
#
# <committed-list> lies outside the device under test, so it survives a power loss. The workload
# appends the files of /b to it as soon as they are in a committed group: for `ingest` the files of
# a directory after its session ended, for `mount` the files of a burst after its pause, and all
# files after the unmount. check.sh requires every listed file to be complete after a power loss.
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
# shellcheck source=common.sh
. "$here/common.sh"

mode="$1"; repo="$2"; src="$3"; committed="$4"
: > "$committed"
mapfile -t files < <(cd "$src" && find . -type f | sed 's|^\./||' | sort)
case "$mode" in
  ingest)
    # One session per top-level directory, so that power losses can also hit the start and the
    # end of a session.
    name="$(basename "$src")"
    for dir in "$src"/*/; do
      sub="$(basename "$dir")"
      "$dfs" ingest --repository "$repo" "$dir" "/+$name"
      printf '%s\n' "${files[@]}" | { grep "^$sub/" || true; } >> "$committed"
    done
    ;;
  mount)
    target="$5"
    mkdir -p "$target"
    "$dfs" mount --repository "$repo" --read-write "$target" &
    mount_pid=$!
    for _ in $(seq 1 100); do
      mountpoint -q "$target" && break
      sleep 0.1
    done
    mountpoint -q "$target" || { kill "$mount_pid"; echo "the mount did not come up" >&2; exit 1; }
    name="$(basename "$src")"
    third=$(( (${#files[@]} + 2) / 3 ))
    for burst in 0 1 2; do
      burst_files=("${files[@]:$((burst * third)):$third}")
      for rel in "${burst_files[@]}"; do
        mkdir -p "$target/$name/$(dirname "$rel")"
        cp "$src/$rel" "$target/$name/$rel"
      done
      if [ "$burst" -lt 2 ]; then
        sleep 10
        printf '%s\n' "${burst_files[@]}" >> "$committed"
      fi
    done
    fusermount3 -u "$target"
    wait "$mount_pid"
    printf '%s\n' "${files[@]:$((2 * third))}" >> "$committed"
    ;;
  *)
    echo "unknown workload: $mode" >&2
    exit 2
    ;;
esac
