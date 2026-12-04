#!/usr/bin/env bash
# Checks one repository state after a simulated power loss. Runs as the normal user, never as root.
#
#   check.sh <repo> <state-dir> ingest|mount
#
# Uses what prepare.sh left in <state-dir>: the sources src/a and src/b, the list a-kept.txt of the
# files of /a that the template keeps, the template's metadata backup, the small directory
# src/small, and the list committed.txt that the workload writes. Prints one line per failed check
# and exits with 1 if any check failed. The workload that wrote /b decides whether an empty file in
# /b is accepted.
set -uo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
# shellcheck source=common.sh
. "$here/common.sh"

repo="$1"; st="$2"; workload="$3"
case "$workload" in ingest | mount) ;; *) die "unknown workload: $workload" ;; esac
work="$st/work"
failures=0
fail() {
  echo "FAIL: $*"
  failures=$((failures + 1))
}

rm -rf "$work"
mkdir -p "$work"
# The metadata as the power loss left it. Every dfs command below may change it, for example by
# moving the database log into the database when it closes.
cp -r "$repo/meta" "$work/meta-before"

# 1. A write lock that the killed process left behind.
"$dfs" unlock --repository "$repo" > "$work/unlock.out" 2>&1 || true

# 2. The recovery check: a device that honours flushes leaves no damage (DESIGN-DURABILITY-001).
if ! "$dfs" recovery-check --repository "$repo" > "$work/recovery.out" 2>&1; then
  fail "recovery-check failed: $(tr '\n' ' ' < "$work/recovery.out")"
elif ! grep -qE "no damage found|no recovery check is due" "$work/recovery.out"; then
  fail "recovery-check found damage: $(tr '\n' ' ' < "$work/recovery.out")"
fi

# 3. No damage recorded at all.
"$dfs" damage-events --repository "$repo" > "$work/damage.out" 2>&1
grep -qx "no damage recorded" "$work/damage.out" \
  || fail "damage events: $(tr '\n' ' ' < "$work/damage.out")"

# 4. Every live file verifies against its stored hash.
mkdir -p "$work/restore"
"$dfs" restore --repository "$repo" --verify /a "$work/restore" > "$work/restore-a.out" 2>&1 \
  || fail "restore --verify /a: $(tr '\n' ' ' < "$work/restore-a.out")"
has_b=false
if "$dfs" list --repository "$repo" /b > /dev/null 2>&1; then
  has_b=true
  "$dfs" restore --repository "$repo" --verify /b "$work/restore" > "$work/restore-b.out" 2>&1 \
    || fail "restore --verify /b: $(tr '\n' ' ' < "$work/restore-b.out")"
fi

# 5. Every file that the template kept in /a is unchanged, and /a holds nothing else. Every file in
# /b equals its source. After a mount, a file in /b can also be empty: a file that a mount created
# in a committed group can lose its content with the open group. An ingest commits a file only with
# its content.
while IFS= read -r rel; do
  if [ ! -f "$work/restore/a/$rel" ]; then
    fail "/a/$rel is missing"
  elif ! cmp -s "$st/src/a/$rel" "$work/restore/a/$rel"; then
    fail "/a/$rel differs from its source"
  fi
done < "$st/a-kept.txt"
extra_a="$(cd "$work/restore/a" && find . -type f | sed 's|^\./||' | sort \
  | comm -23 - <(sort "$st/a-kept.txt"))"
[ -z "$extra_a" ] \
  || fail "/a holds files the template did not keep: $(echo "$extra_a" | tr '\n' ' ')"
if $has_b && [ -d "$work/restore/b" ]; then
  while IFS= read -r rel; do
    if [ ! -f "$st/src/b/$rel" ]; then
      fail "/b/$rel has no source"
    elif [ "$workload" = mount ] && [ ! -s "$work/restore/b/$rel" ]; then
      :
    elif ! cmp -s "$st/src/b/$rel" "$work/restore/b/$rel"; then
      fail "/b/$rel differs from its source"
    fi
  done < <(cd "$work/restore/b" && find . -type f | sed 's|^\./||')
fi
# 6. Every file that the workload saw in a committed group is complete: a power loss loses at most
# the open group (DESIGN-DURABILITY-001).
if [ -f "$st/committed.txt" ]; then
  while IFS= read -r rel; do
    [ -n "$rel" ] || continue
    if [ ! -f "$work/restore/b/$rel" ]; then
      fail "/b/$rel was committed, but is missing"
    elif ! cmp -s "$st/src/b/$rel" "$work/restore/b/$rel"; then
      fail "/b/$rel was committed, but differs from its source"
    fi
  done < "$st/committed.txt"
fi

# 7. The next write session works, and keeps the overwrite record.
if ! "$dfs" ingest --repository "$repo" "$st/src/small" /+check > "$work/ingest.out" 2>&1; then
  fail "follow-up ingest failed: $(tr '\n' ' ' < "$work/ingest.out")"
elif grep -qi "overwrite record" "$work/ingest.out"; then
  fail "follow-up ingest replaced the overwrite record: $(tr '\n' ' ' < "$work/ingest.out")"
fi

# 8. The template's metadata backup is still valid: the workload only reused space that the backup
# no longer references.
"$dfs" db-check-backup --repository "$repo" "$st/template-backup.sqlite3" > "$work/backup.out" 2>&1
[ "$(head -n 1 "$work/backup.out")" = "valid" ] \
  || fail "db-check-backup: $(tr '\n' ' ' < "$work/backup.out")"

b_files=0; b_empty=0
if [ -d "$work/restore/b" ]; then
  b_files=$(find "$work/restore/b" -type f | wc -l)
  b_empty=$(find "$work/restore/b" -type f -empty | wc -l)
fi
committed=0; [ -f "$st/committed.txt" ] && committed=$(grep -c . "$st/committed.txt")
echo "checked: $(wc -l < "$st/a-kept.txt") files in /a, $b_files files in /b" \
  "($b_empty empty, $committed committed), $failures failed checks"
rm -rf "$work/restore"
[ "$failures" -eq 0 ]
