# parosd-sim: the simulation of parosd (gate 1)

**What it is for.** It says what a journal service must do, and how a run of
it is judged, before any layer of parosd exists. It runs a system under
moonpool-sim: clients make the four calls (`Write`, `Read`, `Truncate`,
`SetLeader`), faults stay on for the whole run, and five judges read one
event stream.

**What it does not do.** It holds no service code: no role, no storage, no
network code of parosd. It depends on no paros crate.

**Can a program that is not paros use it alone?** Yes. Any journal with the
four calls implements two traits (`SystemUnderTest`, `JournalClient`) and
reports its votes as four `tracing` events. Gate 1 does that with a reference
journal of one page.

This is a surface branch. Every body is `todo!()`, the example passes
`cargo check` and does not run yet, and the scenario tests are names with
empty bodies. No code behind the surface is written before you approve it.

## Reading order (about 15 minutes)

1. `src/operation.rs` (2 min): the four calls and every answer. A refusal
   is a value with its view; a call with no answer is `Unknown`.
2. `src/fault.rs` (2 min): the twelve faults, where each comes from in
   moonpool, and the `Contract` of faults that a system survives.
3. `src/event.rs` (2 min): the one event stream, and its table of `tracing`
   names and fields. This table is the whole contract between parosd and
   its simulation.
4. `src/judge.rs` (2 min): the `Judge` trait, the `Verdict`, and the table
   of the five judges with the broken copy that each one must catch. Then
   skim the module doc of each file of `src/judge/` (1 min).
5. `src/system.rs` (1 min): the two traits that a system under test
   implements.
6. `src/reference.rs` (2 min): the reference journal and its six breaks.
7. `examples/reference_journal.rs` (1 min): how a test reads. A campaign of
   the reference is green; a campaign of a broken copy turns its judge red.
8. `tests/scenarios.rs` (2 min): the 23 scenarios, in four groups.
9. `src/workload.rs` and `src/campaign.rs` (skim): the one workload with
   swarm testing, and the campaign of seeds.

## The live page of gate 1

The page draws the reference journal on a time line, one event at a time:

- each call when a client sends it, and its answer when it comes, by
  client;
- each fault, on the machine it hit;
- the verdict of each of the five judges, green or red, as it changes.

What a person can press: step and play; one fault (kill, restart, cut, tear
the last write); a switch to a broken copy, which turns its judge red.

It reads the same `parosd.*` events as the judges, and the
`parosd.verdict` event that the judges' bench emits when a verdict
changes. It has no other way to see the system, and it steers nothing: its
buttons are the faults and the calls of the simulation.

It builds the page frame that every later gate reuses: step and play, the
fault buttons, the event log and the time line. A later gate adds only its
drawing. The frame shows that the network, the disk and the time are
simulated, and it works on a phone.

The crate passes `cargo check --target wasm32-unknown-unknown` with
moonpool-sim at 0.9.0 without its default features. A run in a browser is
not tried yet: the build of the page tries it first.

## What it needs from below

From moonpool-sim 0.9.0 only: `Process`, `Workload`, `SimContext`,
`Invariant`, `TraceQuery`, `TraceEvent`, and the fault families
`NetworkFault`, `StorageFault`, `RebootKind`. Nothing is missing. From paros:
nothing.

## Decisions (5)

1. **The fault list.** The ten faults of the plan, plus two that moonpool
   has and the plan did not name: disk errors (an I/O error, a failed sync,
   a disk that fails for good) and slowness (stalls, slow links, a slow
   machine). Each moonpool fault family is in exactly one of the twelve, so
   none is off without a name. *Recommended: yes.*
2. **The reference journal is one machine on the simulated disk.** It syncs
   before each answer and reads its log back at boot. One copy cannot
   survive the rot or the loss of its disk, so its contract leaves out those
   two faults; gate 4 judges them first, on three machines. The other way
   is a reference in plain memory, which tests no disk fault at all.
   *Recommended: one machine on the simulated disk.*
3. **A system reports its votes as plain `tracing` events** (`parosd.boot`,
   `parosd.promise`, `parosd.vote`), emitted once the vote is durable. The
   production code of parosd then depends on `tracing`, never on this
   crate. *Recommended: yes.*
4. **The simulation has its own types** for positions, leader uuids and the
   view, and depends on no paros crate, so a judge cannot share a bug with
   the code it judges. The cost: a small conversion in the client of gate 4.
   *Recommended: yes.*
5. **Gate 1 judges a single-writer journal only.** A multi-writer journal
   is at-least-once and needs other judges; they come with paros-election
   at gate 7, where the plan first uses it. *Recommended: yes.*
