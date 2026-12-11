# parosd-sim

The simulation that judges parosd (gate 1 of the parosd plan): the four calls of a journal, the
faults, the event stream, the judges, and a reference journal with broken copies. Test only:
`publish = false`. `README.md` is the reading order of the surface.

## Rules

- **This is a surface that Pierre approves.** No code behind a `todo!()` before Pierre approves
  the surface in his own words. A change to a public trait, a type, the event table of
  `src/event.rs`, the example or the scenario list goes back to Pierre.
- **Depend on no paros crate.** A judge shares no code with what it judges. A system under test
  reaches this crate through `SystemUnderTest` and `JournalClient`, and reports its votes as
  `tracing` events; its production code never depends on this crate.
- **Every judge has a broken copy that turns it red** (`reference::Break`). A new judge gets its
  break in the same change.
- **Scenarios only grow.** A build may add a scenario. It never removes one, makes a judge less
  strict, or leaves out a fault of a contract (the absolute rule of the root `AGENTS.md`).
- **No pinned seed.** A campaign lets the runner draw its seeds.
- **The crate builds for wasm32**, so the live page of the website runs it.
