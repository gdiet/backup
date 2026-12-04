# shellcheck shell=bash
# The variables below are used by the scripts that source this file.
# shellcheck disable=SC2034
#
# Shared by the unplug scripts. Sourced, not run. They run in Git Bash on Windows and reuse the
# power-loss scripts: make_set for the sources, and check.sh for the checks.

unplug_here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=../power-loss/common.sh
. "$unplug_here/../power-loss/common.sh"
ustate="$root/.local/unplug"
src="$ustate/src"
# dfs is a Windows program. Git Bash would turn its repository paths such as /a into Windows paths,
# so every path given to dfs is a Windows path in the form C:/..., and the conversion is off.
export MSYS_NO_PATHCONV=1

# The Windows form C:/... of a Git Bash path.
win() {
  cygpath -m "$1"
}

# The repository below the base directory $1, a drive such as E: or a directory.
repo_of() {
  local base="$1"
  [ -d "$base/" ] || die "no such drive or directory: $base"
  # cygpath would read a bare drive such as E: as a relative path.
  if [[ "$base" =~ ^[A-Za-z]:$ ]]; then
    echo "$base/dfs-unplug-repo"
  else
    echo "$(win "$base")/dfs-unplug-repo"
  fi
}

# The size in bytes of all files below $1.
bytes_below() {
  find "$1" -type f -exec stat -c %s {} + | awk '{ s += $1 } END { print s + 0 }'
}

# The logical size in bytes of the repository path $2 in the repository $1, as `dfs stats` reports
# it from the committed metadata, or 0 if the path does not exist yet.
committed_bytes() {
  "$dfs" stats --repository "$1" "$2" 2> /dev/null \
    | awk '$1 == "logical" && $2 == "size:" { print $3; found = 1 } END { if (!found) print 0 }'
}
