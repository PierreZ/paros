# paros-controller

The journal controller of paros: a pure function that reads the feedback of the deployments of
one journal of `paros-consensus` and decides at most one order. It replaces a silent acceptor
with a spare that the caller offers, or it retires a node that left every configuration. It has
no I/O, no clock and no randomness, and it builds for wasm32.

paros is a learning project. It is not for production. Releases go to crates.io as
`paros-controller`, and through the `paros` facade as `paros::controller`.

## How a driver uses it

1. Read the `feedback()` of each `ColocatedNode`, `ProxyLeader` and `Matchmaker` of the journal,
   and give it to a `View` (`observe_node`, `observe_proxy`, `observe_matchmaker`).
2. At each tick of the controller, call `View::tick`, then `evaluate(&view, &spares, &policy)`;
   `spares` names the spare nodes and the spare matchmakers, in the order of preference.
3. Carry the `Decision`:
   - `Order::Reconfigure { leader, ballot, since, config }`: when the node `leader` still leads
     at `ballot` with its configuration bound to `since`, call `ColocatedNode::reconfigure`.
   - `Order::Retire { node, watermark }`: call `ColocatedNode::check_retirement`, then
     `may_retire`, on that node. Keep the order at the node: once the matchmakers checked it,
     the rules order no more, and the node retires when `may_retire(watermark)` holds.
   - `Order::StepDown { leader, ballot }`: when the node `leader` still leads at `ballot`, call
     `ColocatedNode::step_down`.
   - `Order::FinishHandover { node, generation, target, replaced }`: on the node `node`, finish the
     handover of the stopped matchmaker set of `generation` toward `target`, as the driver does
     when a matchmaker answers `Stopped` with no successor (`MatchmakerReconfigurer::start`).
     `target` is the kept target, or, once the stop stood for `Policy::install_ticks` ticks, that
     target with each member silent that long replaced by a spare matchmaker (`replaced`). With no
     fresh leader, the order goes to the fresh node with the highest ballot, and only to replace.
   - `Order::HandOver { leader, generation, target }`: on the node `leader`, hand the matchmaker
     set of `generation` over to `target`, as an operator does (`MatchmakerReconfigurer::start`).
     `target` is the set in force with a spare matchmaker of `Spares::matchmakers` in place of a
     member that never serves it.
   - `Decision::Hold(reason)` or `Decision::Steady`: do nothing.

Each order is a call that the consensus core judges again, so a late or wrong view costs work,
never safety. Two controllers at the same time are safe (`specs/tla/retire-fence/`).

`examples/heal.rs` walks through five rules: `cargo run -p paros-controller --example heal`.
The rules are one ordered table, in the doc of `src/rules.rs`. The design is
`docs/architecture/04-8-journal-controller.md` §4.8.
