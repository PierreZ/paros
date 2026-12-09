---
name: upstream-to-moonpool
description: Handle a moonpool limitation paros exposes - decide whether it is reusable simulator infrastructure (open a focused issue in PierreZ/moonpool with downstream evidence, the smallest API asked for, determinism constraints and acceptance criteria, keep paros-side defense in depth) or a paros bug (fix here), and advance the moonpool version (every moonpool line, paros-consensus's moonpool-assertions first) once the fix is published and the gates pass. Also use for any moonpool API question - consult the LLM docs first.
---

# Upstreaming to moonpool

paros depends on moonpool through **crates.io versions**: `paros-consensus`'s
optional `moonpool-assertions` line in `crates/lib/paros-consensus/Cargo.toml`,
and the `moonpool-walk`, `moonpool-assertions`, `moonpool-tla` and
`moonpool-explorer` lines of `crates/sim/consensus-sim/Cargo.toml`, all at one
version. When paros work hits a wall in moonpool, the question is whose wall it is.

## First, a moonpool question

For any question about moonpool's APIs or behaviour, read
<https://pierrez.github.io/moonpool/llms.html> before digging through source.
If the site is unreachable, the source of the version in use is under
`~/.cargo/registry/src/*/moonpool-*/`; the `moonpool-consultant` agent knows both.

## Is it moonpool's?

Upstream when the limitation is properly reusable simulator infrastructure:
a fault the world cannot inject, a lifecycle fact a process cannot observe
(the reboot kind after a wipe), a per-group knob the builder lacks, a
determinism hole in the runtime. Keep it in paros when it is a protocol bug, or a policy only paros needs.

## Filing the issue (`PierreZ/moonpool`)

One focused issue per limitation, through the GitHub MCP tools, containing:

1. **Downstream evidence**: the paros scenario, the file and the workaround
   or gap, a seed or gate name if there is one.
2. **The smallest requested API or behaviour**, in moonpool's own terms
   (builder method, `FaultContext` primitive, `Process` hook), not paros's.
3. **Deterministic replay constraints**: which draws it may add, that it must
   be a pure function of the seed, that a recipe must still replay.
4. **Testable acceptance criteria**: the moonpool-side test that would prove
   it (`crates/moonpool-sim/tests/...`).

Link the issue from the relevant paros doc comment and PR. Meanwhile keep a
safe paros-side defense in depth (a harness stand-in, a guarded assumption),
never a silent local reimplementation of simulator infrastructure.

## Advancing the version

1. Set the new version on every moonpool line (the files above), then run
   `cargo update -p moonpool-assertions` (and the other moonpool crates) and
   commit the updated `Cargo.lock`. Use a published version: a git pin makes
   the `cargo publish --dry-run` step of the `checks` job red until moonpool
   publishes the API, and blocks a paros release.
2. Read moonpool's changes between the two versions for anything that changes
   the assertion macros the core's `probe!` uses.
3. Run the gates of the root `AGENTS.md` (*Build, test, gates*).
4. Delete the paros-side stand-in the upstream fix replaces, in the same PR,
   and note the version in the commit message.
