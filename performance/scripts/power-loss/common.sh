# shellcheck shell=bash
# The variables below are used by the scripts that source this file, and the functions use $user,
# which those scripts set.
# shellcheck disable=SC2034,SC2154
#
# Shared by the power-loss scripts. Sourced, not run.
#
# The repository root defaults to the checkout that holds these scripts. DFS_REPO_ROOT overrides
# it, so that the scripts of one checkout can drive the build and the state of another.

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
root="${DFS_REPO_ROOT:-$(cd "$here/../../.." && pwd)}"
state="$root/.local/power-loss"
dfs="$root/target/release/dfs"
# Where the flakey file system is mounted, and where a dfs mount of the workload goes.
mnt="$state/mnt"
fuse_mnt="$state/fuse"
flakey="dfs-flakey"
# Both options make ext4 stricter: `data=writeback` drops the ordering of file data before
# metadata, and `noauto_da_alloc` drops the implicit flush on rename and truncate. Together they
# keep ext4 from hiding a missing fsync.
ext4_opts="data=writeback,noauto_da_alloc"
loop_dev=""
sectors=""

die() {
  echo "error: $*" >&2
  exit 1
}

require_root() {
  [ "$(id -u)" -eq 0 ] || die "run as root: wsl.exe -d Debian -u root -- $0 --user <name> ..."
}

# Runs a command as $user, with that user's home directory.
as_user() {
  local home
  home="$(getent passwd "$user" | cut -d: -f6)"
  setpriv --reuid="$user" --regid="$(id -g "$user")" --init-groups -- \
    env HOME="$home" PATH="/usr/local/bin:/usr/bin:/bin" "$@"
}

# Like as_user, but replaces the current shell, so that a background subshell keeps its pid.
exec_as_user() {
  local home
  home="$(getent passwd "$user" | cut -d: -f6)"
  exec setpriv --reuid="$user" --regid="$(id -g "$user")" --init-groups -- \
    env HOME="$home" PATH="/usr/local/bin:/usr/bin:/bin" "$@"
}

# Generates a source set of about $2 MiB in the directory $1, from the seed $3: files in d0 to d3,
# each with e0 to e2 below it. Mostly small files, some large ones, and every tenth file a duplicate
# of the one before it, so that deduplication takes part. Sizes and contents are deterministic: the
# sizes come from the seeded RANDOM, the contents from AES-CTR over zeros, keyed by the seed and
# the file number. Also used by the unplug scripts, in Git Bash on Windows.
make_set() {
  local dir="$1" budget=$(( $2 * 1024 * 1024 )) seed="$3" total=0 i=0 size prev=""
  RANDOM="$seed"
  mkdir -p "$dir"
  while [ "$total" -lt "$budget" ]; do
    local sub="$dir/d$((i % 4))/e$((i % 3))"
    mkdir -p "$sub"
    if [ -n "$prev" ] && [ $((i % 10)) -eq 9 ]; then
      cp "$prev" "$sub/f$i"
    else
      if [ $((i % 5)) -eq 0 ]; then
        size=$(( (RANDOM * 32768 + RANDOM) % (16 * 1024 * 1024) + 1024 ))
      else
        size=$(( (RANDOM * 32768 + RANDOM) % (1024 * 1024) + 1024 ))
      fi
      [ "$size" -le "$budget" ] || size="$budget"
      # The zeros come through a pipe: the openssl of Git Bash is a Windows program and cannot
      # read /dev/zero itself. CTR mode adds no padding, so the output has exactly $size bytes.
      head -c "$size" /dev/zero \
        | openssl enc -aes-128-ctr -nosalt -K "$(printf '%016x%016x' "$seed" "$i")" -iv 0 \
          2> /dev/null > "$sub/f$i"
    fi
    prev="$sub/f$i"
    [ -s "$prev" ] || { echo "make_set: $prev is empty" >&2; return 1; }
    total=$(( total + $(stat -c %s "$prev") ))
    i=$((i + 1))
  done
}

# Attaches the image $1 through a loop device and a pass-through flakey target, and mounts it.
attach() {
  modprobe dm-flakey
  loop_dev="$(losetup --find --show "$1")"
  sectors="$(blockdev --getsz "$loop_dev")"
  # flakey <dev> <offset> <up seconds> <down seconds>: always up for an hour.
  dmsetup create "$flakey" --table "0 $sectors flakey $loop_dev 0 3600 0"
  mkdir -p "$mnt"
  mount -o "$ext4_opts" "/dev/mapper/$flakey" "$mnt"
}

# From now on, every write is reported as done but never reaches the device: a power loss.
# `--nolockfs` keeps the suspend from flushing the file system first.
drop_writes() {
  dmsetup suspend --nolockfs "$flakey"
  dmsetup load "$flakey" --table "0 $sectors flakey $loop_dev 0 0 3600 1 drop_writes"
  dmsetup resume "$flakey"
}

allow_writes() {
  dmsetup suspend --nolockfs "$flakey"
  dmsetup load "$flakey" --table "0 $sectors flakey $loop_dev 0 3600 0"
  dmsetup resume "$flakey"
}

# Unmounts the flakey file system after the power loss, and waits until nothing holds the device
# open. A process of the workload can still hold the mount for a moment after it was killed. A lazy
# unmount is not enough then: the file system lives on until its last user is gone, and its final
# writes would reach the device after allow_writes, on top of a state that misses the dropped
# writes. Fails if the device is still open after 30 s.
unmount_after_loss() {
  for _ in $(seq 1 300); do
    if mountpoint -q "$mnt"; then umount "$mnt" 2> /dev/null || true; fi
    if ! mountpoint -q "$mnt" \
      && [ "$(dmsetup info -c --noheadings -o open "$flakey")" -eq 0 ]; then
      return 0
    fi
    sleep 0.1
  done
  echo "error: $mnt is still busy 30 s after the power loss" >&2
  return 1
}

# Unmounts the FUSE mount point, also when its process is dead and the mount point answers
# ENOTCONN, which `mountpoint` does not recognize as a mount.
unmount_fuse() {
  if findmnt -n "$fuse_mnt" > /dev/null 2>&1; then umount -l "$fuse_mnt" || true; fi
}

# Unmounts, removes the flakey target and detaches the loop device. Never fails.
detach() {
  unmount_fuse
  if mountpoint -q "$mnt" 2>/dev/null; then umount "$mnt" || umount -l "$mnt" || true; fi
  if dmsetup info "$flakey" > /dev/null 2>&1; then dmsetup remove "$flakey" || true; fi
  if [ -n "$loop_dev" ]; then losetup -d "$loop_dev" 2> /dev/null || true; fi
  loop_dev=""
}
