#!/usr/bin/env bash
# Fails when the journal names a quorum system outside the one file that
# knows the quorum system of a journal.
#
# Every configuration of a journal has the quorum system of its
# `JournalConfig::quorum` (a majority or an acceptor grid, #1868 (roles in the
# journal)). A literal `QuorumSystem::Majority` or `QuorumSystem::Grid` in the
# code of paros-journal or paros-journal-moonpool builds a configuration with
# a quorum system that may not be the journal's. So outside test code a
# literal may appear only in `paros-journal/src/config.rs` (the home of
# `JournalConfig`) and as a pattern: of a match arm (the text before `=>`),
# of `matches!`, or of a `let`.
# Test code is a file named `tests.rs`, a file under a `tests/` folder, and
# the item after each line that starts with `#[cfg(test)]`: one line that
# ends with `;` (a `mod tests;`), or the block that its first `{` opens, to
# its closing `}`.
#
# Usage: check-journal-quorum.sh [--self-test] [root]
set -euo pipefail

check() {
  local root=$1 hits=""
  while IFS= read -r file; do
    case "$file" in
      */paros-journal/src/config.rs | */tests.rs | */tests/*) continue ;;
    esac
    hit=$(awk -v f="$file" '
      function braces(line,   o, c) {
        o = gsub(/\{/, "{", line); c = gsub(/\}/, "}", line)
        return o - c
      }
      depth > 0 { depth += braces($0); next }
      pending {
        if ($0 ~ /\{/) { depth = braces($0); pending = 0; next }
        if ($0 ~ /;/) { pending = 0; next }
        next
      }
      /^[[:space:]]*#\[cfg\(test\)\]/ {
        rest = $0; sub(/.*#\[cfg\(test\)\]/, "", rest)
        if (rest ~ /\{/) { depth = braces(rest); next }
        if (rest ~ /;/) { next }
        pending = 1; next
      }
      /QuorumSystem::(Majority|Grid)/ {
        line = $0
        # A match arm: only the text after its `=>` may build a configuration.
        if (line ~ /QuorumSystem::(Majority|Grid)[^=]*=>/) { sub(/^[^=]*=>/, "", line) }
        # A pattern of `matches!` or of a `let`: it tests a quorum system.
        gsub(/matches!\([^,]*,[[:space:]]*QuorumSystem::(Majority|Grid)/, "", line)
        gsub(/let[[:space:]]+QuorumSystem::(Majority|Grid)[^=]*=/, "", line)
        if (line ~ /QuorumSystem::(Majority|Grid)/) { print f ":" NR ": " $0 }
      }
    ' "$root/$file")
    if [[ -n "$hit" ]]; then hits+="$hit"$'\n'; fi
  done < <(cd "$root" && find crates/lib -path '*/paros-journal*/src/*' -name '*.rs' | sort)
  if [[ -n "$hits" ]]; then
    echo "a quorum system is named outside JournalConfig; use JournalConfig::configuration:" >&2
    printf '%s' "$hits" >&2
    return 1
  fi
}

if [[ "${1:-}" == "--self-test" ]]; then
  dir=$(mktemp -d)
  trap 'rm -rf "$dir"' EXIT
  mkdir -p "$dir/crates/lib/paros-journal/src"
  printf 'let m = matches!(q, QuorumSystem::Grid { .. });\nif let QuorumSystem::Grid { cols, .. } = q {}\nmatch q {\n    QuorumSystem::Majority => 1,\n    QuorumSystem::Grid { rows, cols } => rows,\n}\n#[cfg(test)]\nlet a = QuorumSystem::Majority;\n' \
    >"$dir/crates/lib/paros-journal/src/a.rs"
  check "$dir" || { echo "self-test: a clean tree fails" >&2; exit 1; }
  planted() {
    printf '%b' "$2" >"$dir/crates/lib/paros-journal/src/p.rs"
    if check "$dir" 2>/dev/null; then
      echo "self-test: the check does not find $1" >&2
      exit 1
    fi
    rm "$dir/crates/lib/paros-journal/src/p.rs"
  }
  planted "a grid literal" 'let g = AcceptorConfig::try_new(m, QuorumSystem::Grid { rows: 2, cols: 2 });\n'
  planted "a literal after the arrow of a match arm" \
    'QuorumSystem::Majority => AcceptorConfig::try_new(m, QuorumSystem::Majority),\n'
  planted "a literal after a comment that names cfg(test)" \
    '/// see #[cfg(test)]\nfn d() {\n    let d = QuorumSystem::Majority;\n}\n'
  printf 'let b = (members, QuorumSystem::Majority);\n' >"$dir/crates/lib/paros-journal/src/b.rs"
  if check "$dir" 2>/dev/null; then
    echo "self-test: the check does not find a planted majority literal" >&2
    exit 1
  fi
  rm "$dir/crates/lib/paros-journal/src/b.rs"
  printf '#[cfg(test)] mod owners;\n#[cfg(test)]\nmod x;\nfn f() {\n    let c = (m, QuorumSystem::Majority);\n}\n' \
    >"$dir/crates/lib/paros-journal/src/c.rs"
  if check "$dir" 2>/dev/null; then
    echo "self-test: a literal after a test module declaration is not found" >&2
    exit 1
  fi
  exit 0
fi

check "${1:-$(dirname "$0")/..}"
