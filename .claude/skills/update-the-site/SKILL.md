---
name: update-the-site
description: Keep the paros website (Astro under website/site/, one style for every page, the design system in website/shared/) in step with the code - map a change of paros-consensus, the trace harness or the wasm engine to the page that shows it, keep every named symbol and command real, and verify with npm run build plus a 390 px and 1280 px check in both themes. Use after changing a protocol rule, a role, the step-through engine, or when asked to explain part of paros on the site.
---

# Update the site

The site (`website/site/`) does three jobs in short pages: it teaches the Paxos flavors
paros builds, it shows how paros is built on the real `paros-consensus` in the browser, and it
lets a visitor use the journal service, a cell of parosd, in the browser. Read
`website/site/AGENTS.md` first: it has the page map and the style rules.

| Changed | Page (`website/site/src/pages/`) |
|---|---|
| what paros is now | `index.astro` |
| parosd, the eleven goals (`docs/design/goals.md`, "The goals"), the version at the tag `v0.2.0-alpha.1` | `parosd/index.astro` |
| the design of parosd: no page until its code is built; `parosd/index.astro` links [`docs/architecture/` at 7c5f3ab](https://github.com/PierreZ/paros/tree/7c5f3ab/docs/architecture) | `parosd/index.astro` |
| single decree | `paxos/single-decree.md` |
| slots, the leader, persist-before-send, reads | `paxos/multi-paxos.md` |
| matchmakers, reconfiguration, GC | `paxos/matchmaker.md` |
| proxy leaders, batchers, replicas | `paxos/compartmentalized.md` |
| quorum systems, grids | `paxos/quorums.md` |
| the Paxos section's landing page, the order of the flavors | `paxos/index.astro` |
| a knowledge card in `docs/knowledge/concepts/` | `paxos/concepts.astro`: a new card needs its entry in `SHOWN`, or the build fails |
| the top bar | `src/nav.ts` |
| the sans-IO core, `Ready`, `advance()`, the driver contract | `consensus/driver.md` |
| a deployment (`ColocatedNode`, `ProxyLeader`, `ReplicaNode`, `Matchmaker`), a role, a flavor type or an example | `consensus/index.astro` (the flavor table), `consensus/deployments.md` |
| a trace view, a walk flavor of consensus-sim, the mutants | `consensus/proof.md` |
| a safety claim, its model or invariant, a trace spec, a walk or oracle of consensus-sim, a planted mutant, an open issue that a claim waits on | `engineering/index.astro` (the safety case: its row and its state) |
| the absolute rule of simulation, the walks, the trace harness, the coverage gate | `engineering/simulation.md` |
| cargo-mutants, the assertions | `engineering/mutants.md` (the score of a run, with its date) |
| the grid quorum system, the column of a slot | `engineering/grid-quorums.md` |
| `crates/support/paros-wasm` (the `paxos` feature) or a `paros-consensus` type its views read | the step-through traces: run `cargo test -p paros-wasm --test paxos_traces` and commit `website/site/src/traces` |
| `crates/support/paros-wasm` (the `cell` feature), the JSON of `parosctl <thing> status`, or a command of `docs/demo.md` | `website/site/public/playground/` (`website/site/AGENTS.md`, "The playground") |

Every symbol, path and command a page names must exist: `grep -rn "<symbol>" crates/`
before you write it. When a page moves, add a redirect in `astro.config.mjs`.

## Verify

```bash
nix develop --command scripts/build-wasm.sh                        # the wasm of the live parts
nix develop --command bash -c 'cd website/site && npm ci && npm run build && npm run check-links'
nix develop .#site --command bash -c 'cd website/site && npm test'  # browser smoke test
cd website/site && npm run dev                                      # live preview
```

Look at each page you changed at 390 px and 1280 px, light and dark. The site is built,
link-checked and smoke-tested by `.github/workflows/pages.yml` on every pull request that
touches `website/`, `paros-wasm`, `paros-consensus` or the knowledge base
cards (`docs/knowledge/concepts*`), and deployed on
push to `main` (`website/site/AGENTS.md`, "Tests").
