#!/usr/bin/env bash
# Build the helper that runs blocks on the bank of Agave v4.5.0, without
# modifying the supplied Agave checkout.
set -euo pipefail
revision=889c59a6add6f8f9ee10aa604d8efd93cd788353
if [[ $# -ne 1 ]]; then
  echo "usage: $0 /path/to/agave" >&2
  exit 2
fi
agave=$(cd "$1" && pwd)
[[ "$(git -C "$agave" rev-parse "$revision^{commit}")" == "$revision" ]]
source_dir=$(cd "$(dirname "$0")" && pwd)
work=$(mktemp -d "${TMPDIR:-/tmp}/mithril-agave-4.5.0.XXXXXX")
git -C "$agave" archive "$revision" | tar -x -C "$work"
mkdir -p "$work/ledger-tool/src/bin"
cp "$source_dir/main-4.5.0.rs" "$work/ledger-tool/src/bin/mithril_oracle.rs"
# Three dependencies, and an existing read-only accessor made public. Bank
# behavior is unchanged.
(cd "$work" && patch -p1 < "$source_dir/agave-4.5.0.patch")
# RocksDB's bindgen dependency needs libclang at build and dynamic-load time.
if [[ $(uname -s) == Darwin && -z ${LIBCLANG_PATH:-} ]]; then
  for dir in "$(xcode-select -p)/usr/lib" "$(xcode-select -p)/Toolchains/XcodeDefault.xctoolchain/usr/lib"; do
    [[ -f "$dir/libclang.dylib" ]] && export LIBCLANG_PATH=$dir
  done
  export DYLD_FALLBACK_LIBRARY_PATH="${LIBCLANG_PATH:-}${DYLD_FALLBACK_LIBRARY_PATH:+:$DYLD_FALLBACK_LIBRARY_PATH}"
fi
(cd "$work/dev-bins" && cargo build --locked -p agave-ledger-tool --bin mithril_oracle)
printf '\nExecutable: %s\n' "${CARGO_TARGET_DIR:-$work/dev-bins/target}/debug/mithril_oracle"
printf 'Run the comparison with MITHRIL_AGAVE450_ORACLE set to that absolute path.\n'
