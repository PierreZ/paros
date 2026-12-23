# paros-controller

The journal controller of paros: a pure function that reads the feedback of the deployments of
one journal of `paros-consensus` and decides at most one order. It replaces a silent acceptor
with a spare that the caller offers, or it retires a node that left every configuration. It has
no I/O, no clock and no randomness, and it builds for wasm32.

paros is a learning project. It is not for production. Releases go to crates.io as
`paros-controller`, and through the `paros` facade as `paros::controller`.

## How a driver uses it

1. Read the `feedback()` of each `ColocatedNode`, `ProxyLeader` and `Matchmaker` of the journal,
   and give it to a `View` (`observe_node`, `observe_proxy`, `observe_matchmaker`, and
   `observe_lost` for a node that answers that its store is lost).
2. At each tick of the controller, call `View::tick`, then `evaluate(&view, &spares, &policy)`;
   `spares` names the spare nodes and the spare matchmakers, in the order of preference.
3. Carry the `Decision`:
   - `Order::Configure { leader, ballot, since, config }`: when the node `leader` still leads
     at `ballot` with its configuration bound to `since`, call
     `ColocatedNode::order_configuration`: the leader moves to `config` and stores it durably, so a
     restart in the middle of the move campaigns with it; a refused move stores nothing. The
     controller is the owner of acceptor configurations (MMP §4.2). It keeps nothing on disk and
     derives each order from its view again, so it orders again while its rules still want a move.
   - `Order::Retire { node, watermark }`: call `ColocatedNode::check_retirement`, then
     `may_retire`, on that node. Keep the order at the node: once the matchmakers checked it,
     the rules order no more, and the node retires when `may_retire(watermark)` holds.
   - `Order::StepDown { leader, ballot }`: when the node `leader` still leads at `ballot`, call
     `ColocatedNode::step_down`.
   - `Order::RunHandover { set, target }`: the controller itself runs a handover of the
     matchmaker set `set` toward `target` with a `MatchmakerReconfigurer` of the core: it is the
     one owner of the set (#1766). `set` is the set in force, or a set that a stop froze; `target`
     has the same size, with a spare matchmaker of `Spares::matchmakers` in place of each member
     that does not serve the set, or is the set itself when no spare answers. A matchmaker whose
     store is lost is no spare.
   - `Order::Publish { set, to }`: the controller itself tells `to` that `set` was chosen: the
     `Chosen` request of the core to a matchmaker, or `ColocatedNode::learn_matchmakers` on a node.
   - `Decision::Hold(reason)` or `Decision::Steady`: do nothing.

Each order is a call that the consensus core judges again, so a late or wrong view costs work,
never safety. Two controllers at the same time are safe ([`specs/tla/retire-fence/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/retire-fence/)).

`examples/heal.rs` walks through five rules: `cargo run -p paros-controller --example heal`.
The rules are one ordered table, in the doc of `src/rules.rs`. The design is
`docs/design/journal-controller.md`.
