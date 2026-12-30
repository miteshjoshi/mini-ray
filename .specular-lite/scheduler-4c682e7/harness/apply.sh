#!/usr/bin/env bash
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../../.." && pwd)
work=${1:?supply a new scratch directory}
mkdir "$work"
cp "$root/Cargo.toml" "$root/Cargo.lock" "$work/"
cp -R "$root/crates" "$work/"
for crate in scheduler head; do
  dest="$work/crates/mini-ray-$crate"
  printf '\nserde_json.workspace = true\n' >> "$dest/Cargo.toml"
  cp "$here/src/$crate.rs" "$dest/src/tla_capture.rs"
  if [[ $crate == head ]]; then
    printf '\n#[cfg(test)]\n' >> "$dest/src/lib.rs"
  fi
  printf '\nmod tla_capture;\n' >> "$dest/src/lib.rs"
done
cp "$here/src/wire.rs" "$work/crates/mini-ray-head/src/wire.rs"
cat >> "$work/crates/mini-ray-head/Cargo.toml" <<'TOML'

[dev-dependencies]
mini-ray-worker = { path = "../mini-ray-worker" }
mini-ray-runtime.workspace = true
tokio-stream = { version = "0.1", features = ["net"] }
TOML
