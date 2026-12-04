#!/usr/bin/env bash
# Prepares the unplug test: the release build and the sources on the internal disk. Runs in Git
# Bash on Windows.
#
#   performance/scripts/unplug/prepare.sh
#
# The sources go to <repository root>/.local/unplug/src (git-excluded): a with 100 MiB for the
# template, b with 2000 MiB for the workload, and small with 1 MiB for the follow-up ingest of the
# check. A second run keeps existing sources.
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
# shellcheck source=common.sh
. "$here/common.sh"

cargo build --quiet --release --manifest-path "$(win "$root")/Cargo.toml" -p cli
if [ ! -d "$src" ]; then
  rm -rf "$ustate/src.tmp"
  make_set "$ustate/src.tmp/a" 100 1
  make_set "$ustate/src.tmp/b" 2000 2
  make_set "$ustate/src.tmp/small" 1 3
  mv "$ustate/src.tmp" "$src"
fi
echo "prepared: $(bytes_below "$src/a") bytes in a, $(bytes_below "$src/b") bytes in b"
