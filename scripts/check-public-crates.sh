#!/usr/bin/env bash
# What a user of a published crate meets first (AGENTS.md, "A lesson becomes a
# rule"; the developer-experience review of 2026-12-05):
#
# 1. The workspace `rust-version` is the toolchain of `rust-toolchain.toml`
#    (major.minor), and each crate that release-plz publishes inherits it. A
#    user on an older toolchain then gets cargo's own message, not a compile
#    error inside the crate.
# 2. The sources and READMEs of the published library crates name no `paros::`
#    path that the facade does not have. The facade has one module per layer (`paros::consensus`,
#    `paros::controller`); a name such as `paros::LogStorage` is a type of a
#    removed crate, and a reader looks for it in vain. rustdoc checks the
#    links, not the code text, so this check reads the text.
set -euo pipefail
cd "$(dirname "$0")/.."

fail=0

channel=$(sed -n 's/^channel = "\([0-9]*\.[0-9]*\).*"/\1/p' rust-toolchain.toml)
declared=$(sed -n '/^\[workspace.package\]/,/^\[/s/^rust-version = "\(.*\)"/\1/p' Cargo.toml)
if [ -z "$channel" ] || [ "$channel" != "$declared" ]; then
  echo "rust-version of [workspace.package] is '$declared', the toolchain is '$channel'"
  fail=1
fi

# The published crates: every manifest under crates/ without `publish = false`.
published=()
while IFS= read -r manifest; do
  grep -q '^publish = false' "$manifest" || published+=("$manifest")
done < <(find crates -name Cargo.toml -not -path '*/target/*' | sort)
if [ "${#published[@]}" -eq 0 ]; then
  echo "no published crate found under crates/"
  fail=1
fi

for manifest in "${published[@]}"; do
  if ! grep -q '^rust-version.workspace = true$' "$manifest"; then
    echo "$manifest: a published crate inherits rust-version (rust-version.workspace = true)"
    fail=1
  fi
done

dirs=()
for manifest in "${published[@]}"; do
  dir=$(dirname "$manifest")
  dirs+=("$dir/src")
  [ -f "$dir/README.md" ] && dirs+=("$dir/README.md")
done
stale=$(grep -rnoE '`paros::[A-Za-z_]+' "${dirs[@]}" \
  | grep -vE '`paros::(consensus|controller)$' || true)
if [ -n "$stale" ]; then
  echo "a published crate names a paros:: path that the facade does not have:"
  echo "$stale"
  fail=1
fi

exit "$fail"
