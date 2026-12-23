// Figure 4 of the paper (f = 1, three proxy leaders), with the same machines.
// The replicas are beside the proposers, so that no message crosses a row.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "A proxy leader runs Phase 2",
  grid: [4, 4],
  actors: [
    { id: "c1", kind: "client", label: "c1", at: [0, 0] },
    { id: "c2", kind: "client", label: "c2", at: [1, 0] },
    { id: "c3", kind: "client", label: "c3", at: [2, 0] },
    { id: "p1", kind: "leader", label: "p1", at: [0, 1] },
    { id: "p2", kind: "proposer", label: "p2", at: [1, 1] },
    { id: "r1", kind: "replica", label: "r1", at: [2, 1] },
    { id: "r2", kind: "replica", label: "r2", at: [3, 1] },
    { id: "l1", kind: "proxy-leader", label: "l1", at: [0, 2], hidden: true },
    { id: "l2", kind: "proxy-leader", label: "l2", at: [1, 2], hidden: true },
    { id: "l3", kind: "proxy-leader", label: "l3", at: [2, 2], hidden: true },
    { id: "a1", kind: "acceptor", label: "a1", at: [0, 3] },
    { id: "a2", kind: "acceptor", label: "a2", at: [1, 3] },
    { id: "a3", kind: "acceptor", label: "a3", at: [2, 3] },
  ],
  groups: [{ id: "L", title: "proxy leaders", members: ["l1", "l2", "l3"], hidden: true }],
  steps: [
    // v2: meter (p1, l1, l2, l3)
    { say: "Three proxy leaders stand between the leader and the acceptors. A counter shows the messages of a machine.",
      do: [
        { op: "show", id: ["L", "l1", "l2", "l3"] },
        { op: "mark", id: "L", state: "new" },
        { op: "set", id: "p1", lines: ["0 msgs"] },
        { op: "set", id: "l1", lines: ["0 msgs"] },
        { op: "set", id: "l2", lines: ["0 msgs"] },
        { op: "set", id: "l3", lines: ["0 msgs"] },
      ] },
    { say: "Client `c1` sends `x` to the leader, as before.",
      do: [
        { op: "msg", from: "c1", to: "p1", label: "x" },
        { op: "hide", id: "L" },
        { op: "set", id: "p1", lines: ["1 msg"] },
      ] },
    { say: "The leader gives `x` log entry 0. It sends one `Phase2a`, to the proxy leader `l2`, and its work is finished.",
      do: [
        { op: "msg", from: "p1", to: "l2", label: "Phase2a⟨0, x⟩" },
        { op: "set", id: "p1", lines: ["2 msgs"] },
        { op: "set", id: "l2", lines: ["1 msg"] },
      ] },
    { say: "`l2` sends the same `Phase2a` to a majority of the acceptors.",
      do: [
        { op: "msg", from: "l2", to: ["a1", "a3"], label: "Phase2a⟨0, x⟩" },
        { op: "set", id: "l2", lines: ["3 msgs"] },
        { op: "mark", id: "a1", state: "voted" },
        { op: "mark", id: "a3", state: "voted" },
        { op: "set", id: "a1", lines: ["0:x"] },
        { op: "set", id: "a3", lines: ["0:x"] },
      ] },
    { say: "The answers of the acceptors go to `l2`, not to the leader. Now `x` is chosen.",
      do: [
        { op: "msg", from: "a1", to: "l2", label: "Phase2b⟨0, x⟩" },
        { op: "msg", from: "a3", to: "l2", label: "Phase2b⟨0, x⟩" },
        { op: "set", id: "l2", lines: ["5 msgs", "0:x ✓"] },
      ] },
    { say: "`l2` tells both replicas.",
      do: [
        { op: "msg", from: "l2", to: ["r1", "r2"], label: "chosen⟨0, x⟩" },
        { op: "set", id: "l2", lines: ["7 msgs", "0:x ✓"] },
        { op: "set", id: "r1", lines: ["0:x"] },
        { op: "set", id: "r2", lines: ["0:x"] },
      ] },
    { say: "One replica answers the client, as before.",
      do: [{ op: "msg", from: "r1", to: "c1", label: "result of x" }] },
    { say: "For each command the leader went from 7 messages to 2. The next command can use a different proxy leader.",
      do: [
        { op: "msg", from: "c2", to: "p1", label: "y" },
        { op: "msg", from: "p1", to: "l3", label: "Phase2a⟨1, y⟩" },
        { op: "set", id: "p1", lines: ["2 for x", "2 for y"] },
        { op: "set", id: "l3", lines: ["1 msg"] },
      ] },
  ],
};
export default scene;
