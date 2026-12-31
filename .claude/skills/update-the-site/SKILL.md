---
name: update-the-site
description: Keep the paros website (Astro under website/site/, one style for every page, the design system in website/shared/) in step with the code - map a change of paros-consensus, the trace harness or the wasm engine to the page that shows it, keep every named symbol and command real, and verify with npm run build plus a 390 px and 1280 px check in both themes. Use after changing a protocol rule, a role, the step-through engine, or when asked to explain part of paros on the site.
---

# Update the site

The site (`website/site/`) shows what paros is today, in five sections: Learn (the Paxos
flavors), Play (a cell of parosd in the browser), The service, The code and The checks. Read
`website/site/AGENTS.md` first: it has the page map and the style rules.

| Changed | Page (`website/site/src/pages/`) |
|---|---|
| what parosd is, the live cell of the home page, where to see each part | `index.astro`, `public/home-cell.js`, `src/where.ts` |
| parosd, the goals (`docs/design/goals.md`, "The goals") | `service/index.astro` |
| a call of the journal (`docs/design/journal-calls.md`) | `service/journal.astro` |
| how a cell works, its crates (`docs/design/cell.md`) | `service/cell.astro` |
| the failure contract (`docs/design/failure-contract.md`) | `service/failures.astro` |
| a timer (`docs/design/timers.md`) | `service/timers.astro` |
| a step of `docs/demo.md` | `service/run.astro` |
| single decree | `paxos/single-decree.md` |
| slots, the leader, persist-before-send, reads | `paxos/multi-paxos.md` |
| matchmakers, reconfiguration, GC | `paxos/matchmaker.md` |
| proxy leaders, batchers, replicas | `paxos/compartmentalized.md` |
| quorum systems, grids | `paxos/quorums.md` |
| the Paxos section's landing page, the order of the flavors | `paxos/index.astro` |
| a knowledge card in `docs/knowledge/concepts/` | `paxos/concepts.astro`: a new card needs its entry in `SHOWN`, or the build fails |
| the top bar, the pages of a section | `src/nav.ts`, `src/sections.ts` |
| a crate or its layer (`scripts/layers.sh`) | `code/index.astro` (`PAGE_OF`) |
| the sans-IO core, `Ready`, `advance()`, the driver contract | `code/driver.md` |
| a deployment (`ColocatedNode`, `ProxyLeader`, `ReplicaNode`, `Matchmaker`), a role, a flavor type | `code/consensus.astro` (the flavor table), `code/deployments.md` |
| the journal library, its reading order (`crates/lib/paros-journal/README.md`) | `code/journal.astro` |
| an example of a library crate | `code/examples.astro` (read from the file) |
| a trace view or a walk flavor of consensus-sim | `checks/walks.md` |
| an oracle, a planted bug, a check of a walk | `checks/claims.astro` (read from the code) |
| a simulation, its judges (its `README.md`), a fault level (`journal-sim/src/level.rs`) | `checks/simulation.astro`, `checks/judges.astro`, `checks/faults.astro` |
| a Quint model, a walk that a model follows (`docs/walk-traces.md`) | `checks/models.astro` |
| cargo-mutants, the assertions | `checks/mutants.md` |
| a CI workflow or job, its comment | `checks/ci.astro` |
| a paper departure | `checks/departures.astro` |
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
