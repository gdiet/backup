#!/usr/bin/env bash
# Prepares the power-loss loop: the release build, the sources and the template image. Run as root;
# every dfs call runs as the given user.
#
#   wsl.exe -d Debian -u root -- performance/scripts/power-loss/prepare.sh --user <name> \
#     [--source-mb N]
#
# State lives in <repository root>/.local/power-loss (git-excluded):
#   src/a, src/b, src/small   the sources; N MiB each for a and b (default 300), 1 MiB for small
#   template.img              ext4 image with a repository: /a ingested, every second file of /a
#                             deleted and reclaimed, so that the free space has many gaps
#   a-kept.txt                the files of /a that the template keeps
#   template-backup.sqlite3   the metadata backup taken at the end of the template
# A second run keeps existing sources and rebuilds only the template.
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
# shellcheck source=common.sh
. "$here/common.sh"

user=""; source_mb=300
while [ $# -gt 0 ]; do
  case "$1" in
    --user) user="$2"; shift 2 ;;
    --source-mb) source_mb="$2"; shift 2 ;;
    *) die "unknown option: $1" ;;
  esac
done
[ -n "$user" ] || die "--user <name> is required"
require_root
trap detach EXIT

mkdir -p "$state"
chown "$user": "$state"
home="$(getent passwd "$user" | cut -d: -f6)"
as_user "$home/.cargo/bin/cargo" build --quiet --release --manifest-path "$root/Cargo.toml" -p cli

# Sources: mostly small files, some large ones, and every tenth file a duplicate of the one before
# it, so that deduplication takes part. Sizes and contents are deterministic: the sizes come from
# the seeded RANDOM, the contents from AES-CTR over zeros, keyed by the seed and the file number.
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
      openssl enc -aes-128-ctr -nosalt -K "$(printf '%016x%016x' "$seed" "$i")" -iv 0 \
        < /dev/zero 2> /dev/null | head -c "$size" > "$sub/f$i"
    fi
    prev="$sub/f$i"
    total=$(( total + $(stat -c %s "$prev") ))
    i=$((i + 1))
  done
}
if [ ! -d "$state/src" ]; then
  rm -rf "$state/src.tmp"
  as_user bash -c "$(declare -f make_set)
    make_set '$state/src.tmp/a' $source_mb 1 \
      && make_set '$state/src.tmp/b' $source_mb 2 \
      && make_set '$state/src.tmp/small' 1 3"
  mv "$state/src.tmp" "$state/src"
fi

# The template.
rm -f "$state/template.img.tmp"
truncate -s 2G "$state/template.img.tmp"
# Without lazy init, so that no copy of the template keeps initializing in the background.
mkfs.ext4 -q -F -E lazy_itable_init=0,lazy_journal_init=0 "$state/template.img.tmp"
attach "$state/template.img.tmp"
chown "$user": "$mnt"
repo="$mnt/repo"
as_user "$dfs" create-repo --repository "$repo" > /dev/null
as_user "$dfs" ingest --repository "$repo" "$state/src/a" / > /dev/null
mapfile -t files < <(cd "$state/src/a" && find . -type f | sed 's|^\./||' | sort)
: > "$state/a-kept.txt"
for index in "${!files[@]}"; do
  if [ $((index % 2)) -eq 0 ]; then
    as_user "$dfs" del --repository "$repo" "/a/${files[$index]}" > /dev/null
  else
    echo "${files[$index]}" >> "$state/a-kept.txt"
  fi
done
as_user "$dfs" reclaim --repository "$repo" > /dev/null
rm -rf "$state/backup.tmp"
as_user mkdir "$state/backup.tmp"
as_user "$dfs" db-backup --repository "$repo" "$state/backup.tmp" > /dev/null
mv "$state/backup.tmp"/* "$state/template-backup.sqlite3"
rmdir "$state/backup.tmp"
detach
mv "$state/template.img.tmp" "$state/template.img"
chown "$user": "$state/a-kept.txt" "$state/template-backup.sqlite3" "$state/template.img"
echo "prepared: $state/template.img ($(wc -l < "$state/a-kept.txt") files kept in /a)"
