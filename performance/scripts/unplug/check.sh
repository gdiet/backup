#!/usr/bin/env bash
# Checks the repository of the unplug test after the device is back. Runs in Git Bash on Windows.
#
#   performance/scripts/unplug/check.sh <drive or directory>
#
# Runs the checks of the power-loss loop (power-loss/check.sh, see its README) on
# <drive or directory>/dfs-unplug-repo, with the sources, the template backup and the committed
# list that start.sh left in .local/unplug.
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
# shellcheck source=common.sh
. "$here/common.sh"

[ $# -eq 1 ] || die "usage: check.sh <drive or directory>"
repo="$(repo_of "$1")"
bash "$here/../power-loss/check.sh" "$repo" "$(win "$ustate")"
