#!/usr/bin/env python3
"""Plan the CI jobs that a change needs, from the files that it changes.

GitHub runs at most 40 jobs at a time for the account (GitHub Pro). A job that
can find nothing must not take a runner, and a job that can find something must
always run. This script is the one place that decides it:

    scripts/ci-plan.py rust --base <sha>   # rust, consensus = true|false
    scripts/ci-plan.py rust --all          # every job

With `--base`, the changed files are `git diff --name-only <base> HEAD`. An
unknown or empty base (the first push of a branch) plans everything. The
result is written as `key=value` lines to `$GITHUB_OUTPUT`, or to stdout.

**Rust.** `rust` is false when every changed file is browser side or a
document (`NOT_RUST`). The jobs that build and test the Rust code then have
nothing to find: those files are not an input of any Rust build.

**Journal only.** `consensus` is false when every changed file is a file of
a journal crate other than its `Cargo.toml` (`JOURNAL`) or a Markdown file.
The jobs of the consensus
core (the walks, the coverage gate and the wasm tool of
the site) then have nothing to find: their crates (`consensus-sim`,
`paros-wasm` and what they build on) depend on no journal crate, and
`scripts/check-layers.sh` refuses a dependency that points up or sideways,
so no file of a journal crate is an input of their builds. The `test` job
then runs only the tests of the journal crates (`JOURNAL` of the workflow's
`env`). A change of a shared file (`Cargo.toml`, `Cargo.lock`, a script, a
workflow, the flake) runs everything.
"""

from __future__ import annotations

import argparse
import os
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

# The files that no Rust build reads. Keep in step with `paths-ignore` of
# `.github/workflows/rust.yml`, which is a subset of this list.
NOT_RUST = re.compile(r"^(website/|docs/|scripts/build-wasm\.sh$|scripts/specular\.sh$)|\.md$")

# The files of the journal crates (Pierre, 2026-12-11: a change of the journal
# runs no job of the consensus core). Keep in step with `JOURNAL` in the `env`
# of `.github/workflows/rust.yml`.
# A crate's `Cargo.toml` is not one: a manifest can turn on a feature of a
# shared dependency, and Cargo merges features across the workspace build, so
# the consensus code would build differently.
JOURNAL = re.compile(r"^crates/(sim/election-sim|sim/journal-sim|sim/parosd-sim|sim/replicated-state-machine-sim|bin/parosctl|bin/parosd|lib/paros-client|lib/paros-control|lib/paros-journal|lib/paros-journal-moonpool|lib/paros-journal-port|lib/paros-protocol|lib/paros-replicated-state-machine)/(?!Cargo\.toml$)")


def changed_files(base: str | None) -> list[str] | None:
    """The files that the change touches, or None when everything must run."""
    if not base or set(base) == {"0"}:
        return None
    try:
        out = subprocess.run(["git", "diff", "--name-only", base, "HEAD"], cwd=ROOT,
                             check=True, capture_output=True, text=True).stdout
    except subprocess.CalledProcessError as err:
        print(f"no diff from {base} ({err.stderr.strip()}): plan everything", file=sys.stderr)
        return None
    return [line for line in out.splitlines() if line]


def needs_rust(changed: list[str] | None) -> bool:
    return changed is None or any(not NOT_RUST.search(f) for f in changed)


def needs_consensus(changed: list[str] | None) -> bool:
    return changed is None or any(
        not JOURNAL.search(f) and not f.endswith(".md") for f in changed
    )


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("workflow", choices=["rust"])
    ap.add_argument("--base", help="the commit that the change is compared with")
    ap.add_argument("--all", action="store_true", help="plan every job")
    args = ap.parse_args()
    changed = None if args.all else changed_files(args.base)
    result = {
        "rust": str(needs_rust(changed)).lower(),
        "consensus": str(needs_consensus(changed)).lower(),
    }
    text = "".join(f"{k}={v}\n" for k, v in result.items())
    sys.stdout.write(text)
    if out := os.environ.get("GITHUB_OUTPUT"):
        with open(out, "a", encoding="utf-8") as fh:
            fh.write(text)


if __name__ == "__main__":
    main()
