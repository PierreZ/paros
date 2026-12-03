# The cooperative leader handoff, removed on 2026-12-02

Pierre removed the cooperative leader handoff of DPaxos from `paros-consensus` on 2026-12-02.
The goal is one stable version of the core with Matchmaker Paxos and Compartmentalized Paxos
only ("Keep matchmaker and compartmentalized"; plan
<https://claude.ai/artifact/TcGjbWc1kWU5VFRzftjTB7>, table "The work in order", step R4). The
handoff let an elected leader give its ballot, its allocator frontier and its tail to a
successor with no Phase 1. Neither paper that stays needs it: a leader that must move steps
down, and a member wins the next election.

- [`card.md`](card.md) is the knowledge card of the concept, with its sources. It left
  `docs/knowledge/concepts/` with the code.
- [`dpaxos-leader-handoff.md`](dpaxos-leader-handoff.md) is paros's own restatement of DPaxos
  §4.4. It was in `docs/analysis/consensus/`.

The code is in the history of `main`: commit `80909f6` holds all of it. Read a file with
`git show 80909f6:<path>`, or check that commit out.

## What was removed

- **The core** (`paros-consensus`): `node/handoff.rs` (`ColocatedNode::relinquish_to`,
  `on_relinquish`, `can_relinquish`, `handoff_candidates`, `tick_handoff_fence`,
  `HANDOFF_BATCH`, `HANDOFF_FENCE_ELECTIONS`), `Message::Relinquish`, `LeadershipOrigin` and
  `ColocatedNode::leadership_origin`, `RecoveryPolicy` (a recovery now always comes out of a won
  Phase 1) and `RecoveryStep::Undescribed`, the `handoff` counter of `NodeCounters`, the beat
  guard of `on_heartbeat` (a beat at the ballot a node leads came only from the node that handed
  it on), and the handoff move of the proxy model checker (`models/proxy.rs`).
- **The example** `grow`: stage 7, the handoff. The tour has eight stages and eight records.
- **The simulation** (`consensus-sim`): the `handoff` flavor, `Action::Handoff`, the mutant
  `RewindHandoff`, the `relinquish` and `install` events, the trace spec `LeaderHandoffTrace`
  and its rules and edits. The oracle `ONE_PROPOSAL` keeps a control with no handoff:
  `Mutant::TornFanout`, a driver that sends each copy of an `Accept` after the first with
  another command.
- **The models**: `specs/tla/leader-handoff/` and `specs/tla/leader-handoff-elect/`; in
  `specs/tla/node/`, the actions `Relinquish` and `Install`, the variable `origin`, the
  constants `OneHop`, `FrontierGuard`, `PromiseGuard`, `Abdicate`, `Named` and `KeepHigher`, and
  their checks. `Handoff` is now `StepDowns`: TRUE when a leader may step down.
- **The site and the wasm engine** (`paros-wasm`): the `relinquish` verb, the level
  `THE_HANDOFF`, the runs `handoff` and `handoff-lost` of the Multi-Paxos page, and the handoff
  text of the site pages.

## A rule the code keeps with no check

`mark_chosen` never lowers the ballot of a held record of the value (`KeepHigher` in the node
model). With the handoff gone, no check of `node/` fails when the model drops the rule (a 7.8
million state run with three ballots and two commands). Pierre chose on 2026-12-02 to keep the
rule in the code and drop the guard from the model.
