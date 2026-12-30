#!/usr/bin/env python3
"""Plan the CI jobs that a change needs, from the files that it changes.

GitHub runs at most 40 jobs at a time for the account (GitHub Pro). A job that
can find nothing must not take a runner, and a job that can find something must
always run. This script is the one place that decides it:

    scripts/ci-plan.py rust --base <sha>   # rust, consensus, live_cell = true|false
    scripts/ci-plan.py rust --all          # every job
    scripts/ci-plan.py coverage-inputs     # inputs = the hash of the files
    scripts/ci-plan.py self-test           # the plans of a scratch repository

With `--base`, the changed files are `git diff --name-only <base> HEAD`. An
unknown or empty base (the first push of a branch) plans everything. The
result is written as `key=value` lines to `$GITHUB_OUTPUT`, or to stdout.

**Rust.** `rust` is false when every changed file is browser side or a
document (`NOT_RUST`). The jobs that build and test the Rust code then have
nothing to find: those files are not an input of any Rust build.

**Journal only.** `consensus` is false when every changed file is a file of
a journal crate other than its `Cargo.toml` (`JOURNAL`) or a Markdown file.
The jobs of the consensus core (the walks, the coverage gate and the step-through
traces of the site) then have nothing to find: what they build (`consensus-sim`,
the feature `paxos` of `paros-wasm`) depends on no journal crate, and
`scripts/check-layers.sh` refuses a dependency that points up or sideways,
so no file of a journal crate is an input of their builds. The `test` job
then runs only the tests of the journal crates (`JOURNAL` of the workflow's
`env`). A change of a shared file (`Cargo.toml`, `Cargo.lock`, a script, a
workflow, the flake) runs everything. A moved file counts at both its paths:
a file that leaves the core changes the core.

**Live cell only.** `live_cell` is true when every changed file is browser
side, a document, or a file of the live cell of the site (`LIVE_CELL`: the
feature `cell` of `paros-wasm`, its test, and the two scripts that build and
replay its bundle). Only the `wasm` job reads them: no other crate depends on
`paros-wasm`, the feature `paxos` does not build the feature `cell`, and the
test of the live cell is the one test of `paros-wasm` in the campaigns. The
`wasm` job then runs that whole test and the unit tests of the feature `cell`
(`--lib`), and the `test` and `campaigns` jobs do not run. `consensus` is false then too.

**Coverage inputs.** The coverage gate of the consensus core walks fixed root
seeds, so its result is a function of the files that it builds from.
`coverage-inputs` hashes every tracked file of the checkout that is an input
of the consensus jobs by the rule above, the workflow and the flake included.
The workflow runs the gate once for each hash.
"""

from __future__ import annotations

import argparse
import hashlib
import os
import re
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

# The files that no Rust build reads. Keep in step with `paths-ignore` of
# `.github/workflows/rust.yml`, which is a subset of this list.
NOT_RUST = re.compile(r"^(website/|docs/)|\.md$")

# The files of the journal crates (Pierre, 2026-12-11: a change of the journal
# runs no job of the consensus core). Keep in step with `JOURNAL` in the `env`
# of `.github/workflows/rust.yml`.
# A crate's `Cargo.toml` is not one: a manifest can turn on a feature of a
# shared dependency, and Cargo merges features across the workspace build, so
# the consensus code would build differently.
JOURNAL = re.compile(r"^crates/(sim/election-sim|sim/journal-sim|sim/parosd-sim|sim/replicated-state-machine-sim|bin/paros-bench|bin/parosctl|bin/parosd|lib/paros-client|lib/paros-control|lib/paros-journal|lib/paros-journal-moonpool|lib/paros-journal-port|lib/paros-metrics|lib/paros-metrics-prometheus|lib/paros-protocol|lib/paros-replicated-state-machine)/(?!Cargo\.toml$)")


# The files of the live cell of the site (#2045): only the `wasm` job reads them.
# `src/lib.rs` and the manifest of `paros-wasm` are not: they build the feature
# `paxos` too.
LIVE_CELL = re.compile(r"^(crates/support/paros-wasm/(src/cell\.rs|src/cell/|tests/cell\.rs)|scripts/(build-wasm\.sh|cell-in-chromium\.mjs)$)")


def changed_files(base: str | None, root: Path = ROOT) -> list[str] | None:
    """The files that the change touches, or None when everything must run."""
    if not base or set(base) == {"0"}:
        return None
    try:
        out = subprocess.run(["git", "diff", "--name-only", "--no-renames", base, "HEAD"], cwd=root,
                             check=True, capture_output=True, text=True).stdout
    except subprocess.CalledProcessError as err:
        print(f"no diff from {base} ({err.stderr.strip()}): plan everything", file=sys.stderr)
        return None
    return [line for line in out.splitlines() if line]


def needs_rust(changed: list[str] | None) -> bool:
    return changed is None or any(not NOT_RUST.search(f) for f in changed)


def needs_consensus(changed: list[str] | None) -> bool:
    if only_live_cell(changed):
        return False
    return changed is None or any(
        not JOURNAL.search(f) and not LIVE_CELL.search(f) and not f.endswith(".md") for f in changed
    )


def only_live_cell(changed: list[str] | None) -> bool:
    return (changed is not None and any(LIVE_CELL.search(f) for f in changed)
            and all(LIVE_CELL.search(f) or NOT_RUST.search(f) for f in changed))


def coverage_inputs(root: Path = ROOT) -> str:
    """The hash of the tracked files that the consensus jobs read."""
    files = subprocess.run(["git", "ls-tree", "-r", "-z", "HEAD"], cwd=root,
                           check=True, capture_output=True, text=True).stdout.split("\0")
    # One line is `<mode> <type> <object>\t<path>`.
    inputs = [f for f in files if f and needs_rust([p := f.split("\t", 1)[1]])
              and needs_consensus([p])]
    assert inputs, "the consensus jobs read a file"
    return hashlib.sha256("\0".join(inputs).encode()).hexdigest()


def self_test() -> None:
    """Plans changes of a scratch repository, and fails on a wrong plan."""
    # A git hook sets `GIT_DIR` and more: the scratch repository must not
    # become the caller's.
    for name in [name for name in os.environ if name.startswith("GIT_")]:
        del os.environ[name]
    core = "crates/lib/paros-consensus/src/a.rs"
    journal = "crates/lib/paros-journal/src/a.rs"
    cell = "crates/support/paros-wasm/src/cell/a.rs"
    # Each case: the files before, the files after, and the plan (rust,
    # consensus, live_cell).
    cases = [
        ("a journal file", {journal: "1"}, {journal: "2"}, (True, False, False)),
        ("a journal manifest", {}, {"crates/lib/paros-journal/Cargo.toml": "1"}, (True, True, False)),
        ("a document", {}, {"docs/a.md": "1"}, (False, False, False)),
        ("the workflow", {}, {".github/workflows/rust.yml": "1"}, (True, True, False)),
        ("a core file", {core: "1"}, {core: "2"}, (True, True, False)),
        ("a core file moved to a journal crate", {core: "same"}, {journal: "same"}, (True, True, False)),
        ("a core file moved to docs", {core: "same"}, {"docs/a.rs": "same"}, (True, True, False)),
        ("a file of the live cell", {cell: "1"}, {cell: "2"}, (True, False, True)),
        ("the script of the bundles", {}, {"scripts/build-wasm.sh": "1"}, (True, False, True)),
        ("the live cell and its page", {}, {cell: "1", "website/site/public/playground/main.js": "1"}, (True, False, True)),
        ("the live cell and a journal file", {cell: "1", journal: "1"}, {cell: "2", journal: "2"}, (True, False, False)),
        ("the live cell and its library root", {}, {cell: "1", "crates/support/paros-wasm/src/lib.rs": "1"}, (True, True, False)),
        ("another script", {}, {"scripts/check.sh": "1"}, (True, True, False)),
        ("a file of the live cell moved to the core", {cell: "same"}, {core: "same"}, (True, True, False)),
    ]
    for name, before, after, plan in cases:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)

            def git(*command: str, root: Path = root) -> None:
                subprocess.run(["git", *command], cwd=root, check=True)

            def commit(files: dict[str, str], root: Path = root) -> None:
                for old in root.glob("[!.]*"):
                    git("rm", "-rqf", old.name)
                for path, text in {"Cargo.toml": "", **files}.items():
                    (root / path).parent.mkdir(parents=True, exist_ok=True)
                    (root / path).write_text(text, encoding="utf-8")
                git("add", "-A")
                git("-c", "user.name=t", "-c", "user.email=t@t", "-c", "commit.gpgsign=false",
                    "commit", "-qm", "t")

            git("init", "-q")
            commit(before)
            hashed = coverage_inputs(root)
            commit(after)
            changed = changed_files("HEAD^", root)
            got = (needs_rust(changed), needs_consensus(changed), only_live_cell(changed))
            if got[0] is False:
                got = (False, False, False)
            assert got == plan, f"{name}: planned {got}, not {plan}"
            again = coverage_inputs(root)
            assert (again != hashed) == plan[1], f"{name}: the hash of the inputs is wrong"
    print(f"ci-plan: {len(cases)} plans are right")


def write(result: dict[str, str]) -> None:
    """Writes `key=value` lines to stdout, and to `$GITHUB_OUTPUT` if set."""
    text = "".join(f"{k}={v}\n" for k, v in result.items())
    sys.stdout.write(text)
    if out := os.environ.get("GITHUB_OUTPUT"):
        with open(out, "a", encoding="utf-8") as fh:
            fh.write(text)


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("workflow", choices=["rust", "coverage-inputs", "self-test"])
    ap.add_argument("--base", help="the commit that the change is compared with")
    ap.add_argument("--all", action="store_true", help="plan every job")
    args = ap.parse_args()
    if args.workflow == "self-test":
        self_test()
        return
    if args.workflow == "coverage-inputs":
        write({"inputs": coverage_inputs()})
        return
    changed = None if args.all else changed_files(args.base)
    write({
        "rust": str(needs_rust(changed)).lower(),
        "consensus": str(needs_consensus(changed)).lower(),
        "live_cell": str(only_live_cell(changed)).lower(),
    })


if __name__ == "__main__":
    main()
