---
name: upstream-to-moonpool
description: Handle a moonpool limitation paros exposes - decide whether it is reusable simulator infrastructure (open a focused issue in PierreZ/moonpool with downstream evidence, the smallest API asked for, determinism constraints and acceptance criteria) or a paros bug (fix here), and advance the moonpool commit that the root Cargo.toml pins once the fix is on moonpool's main. Also use for any moonpool API question - consult the LLM docs first.
---

# Upstreaming to moonpool

Every moonpool crate of the build comes from **one git commit** of moonpool: the
`[patch.crates-io]` table of the root `Cargo.toml`. Each crate's own line keeps
a crates.io `version`, which a publish uses in place of the patch. When paros
work hits a wall in moonpool, the question is whose wall it is.

## First, a moonpool question

For any question about moonpool's APIs or behaviour, read
<https://pierrez.github.io/moonpool/llms.html> before digging through source.
If the site is unreachable, the source of the commit in use is under
`~/.cargo/git/checkouts/moonpool-*/<first 7 characters of rev>/`; the
`moonpool-consultant` agent knows both.

## Is it moonpool's?

Upstream when the limitation is properly reusable simulator infrastructure:
a fault the world cannot inject, a lifecycle fact a process cannot observe
(the reboot kind after a wipe), a per-group knob the builder lacks, a
determinism hole in the runtime. Keep it in paros when it is a protocol bug,
or a policy only paros needs.

## Filing the issue (`PierreZ/moonpool`)

One focused issue per limitation, containing:

1. **Downstream evidence**: the paros scenario, the file and the gap,
   a seed or gate name if there is one.
2. **The smallest requested API or behaviour**, in moonpool's own terms
   (builder method, `FaultContext` primitive, `Process` hook), not paros's.
3. **Deterministic replay constraints**: which draws it may add, that it must
   be a pure function of the seed, that a recipe must still replay.
4. **Testable acceptance criteria**: the moonpool-side test that would prove
   it (`crates/moonpool-sim/tests/...`).

Link the issue from the relevant paros doc comment and PR. paros gets no
workaround in the meantime: the fix lands in moonpool, then paros advances.

## Advancing the commit

1. Set the new `rev` on every line of `[patch.crates-io]` in the root
   `Cargo.toml`. If moonpool's version changed at that commit, set it on every
   moonpool line of the crates too: cargo ignores a patch whose version does not
   fit the line. Run `cargo check --workspace` and commit the updated
   `Cargo.lock`, where every `moonpool-*` package names the git source.
2. Read moonpool's changes between the two commits for anything that changes
   the assertion macros the core's `probe!` uses, the draws of a seed or the
   fault model.
3. Run the gates of the root `AGENTS.md` (*Build and test*). The public crates
   must still build against the crates.io `version` of their moonpool lines: the
   `cargo publish --dry-run` step of the `checks` job proves it.
4. Delete the paros-side stand-in the upstream fix replaces, in the same PR,
   and name the moonpool change in the commit message.
