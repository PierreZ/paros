// Figure 24 of the paper (f = 1). The added actors of the last two steps are
// our drawing of the text of section 6.2.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "Mencius with every role scaled",
  grid: [4, 4],
  actors: [
    { id: "p1", kind: "leader", label: "p1", at: [0, 0] },
    { id: "p2", kind: "leader", label: "p2", at: [1, 0] },
    { id: "p3", kind: "leader", label: "p3", at: [2, 0] },
    { id: "p4", kind: "leader", label: "p4", at: [3, 0], hidden: true },
    { id: "l1", kind: "proxy-leader", label: "l1", at: [0, 1], hidden: true },
    { id: "l2", kind: "proxy-leader", label: "l2", at: [1, 1], hidden: true },
    { id: "l3", kind: "proxy-leader", label: "l3", at: [2, 1], hidden: true },
    { id: "c1", kind: "client", label: "c1", at: [3, 1] },
    { id: "r1", kind: "replica", label: "r1", at: [0, 2] },
    { id: "r4", kind: "replica", label: "r4", at: [1, 2], hidden: true },
    { id: "r2", kind: "replica", label: "r2", at: [0, 3] },
    { id: "r3", kind: "replica", label: "r3", at: [1, 3], hidden: true },
    { id: "a1", kind: "acceptor", label: "a1", at: [2, 2] },
    { id: "a2", kind: "acceptor", label: "a2", at: [3, 2] },
    { id: "a3", kind: "acceptor", label: "a3", at: [2, 3] },
    { id: "a4", kind: "acceptor", label: "a4", at: [3, 3], hidden: true },
  ],
  groups: [
    { id: "P", title: "leaders", members: ["p1", "p2", "p3"] },
    { id: "P4", title: "more leaders", members: ["p1", "p2", "p3", "p4"], hidden: true },
  ],
  steps: [
    { say: "Here is decoupled Mencius: many leaders, one group of three acceptors, and two replicas." },
    { say: "Add proxy leaders, add an acceptor to make a grid, and add a replica.",
      do: [
        { op: "show", id: ["l1", "l2", "l3", "a4", "r3"] },
        { op: "mark", id: "l1", state: "new" },
        { op: "mark", id: "l2", state: "new" },
        { op: "mark", id: "l3", state: "new" },
        { op: "mark", id: "a4", state: "new" },
        { op: "mark", id: "r3", state: "new" },
      ] },
    { say: "The client sends `x` to any leader.",
      do: [
        { op: "mark", id: "l1", state: "idle" },
        { op: "mark", id: "l2", state: "idle" },
        { op: "mark", id: "l3", state: "idle" },
        { op: "mark", id: "a4", state: "idle" },
        { op: "mark", id: "r3", state: "idle" },
        { op: "msg", from: "c1", to: "p2", label: "x" },
      ] },
    { say: "Leader `p2` orders `x`: it gives `x` one of its log entries. Then it hands `x` to a proxy leader.",
      do: [
        { op: "msg", from: "p2", to: "l2", label: "Phase2a⟨i, x⟩" },
        { op: "set", id: "p2", lines: ["i: x"] },
      ] },
    { say: "The proxy leader sends Phase 2a to one column of the grid.",
      do: [
        { op: "msg", from: "l2", to: ["a1", "a3"], label: "Phase2a⟨i, x⟩" },
        { op: "lit", set: "column", ids: ["a1", "a3"], title: "column 1" },
      ] },
    { say: "The column votes, and the proxy leader counts: `x` is chosen.",
      do: [
        { op: "msg", from: "a1", to: "l2", label: "Phase2b⟨i, x⟩" },
        { op: "msg", from: "a3", to: "l2", label: "Phase2b⟨i, x⟩" },
        { op: "mark", id: "a1", state: "voted" },
        { op: "mark", id: "a3", state: "voted" },
        { op: "mark", id: "l2", state: "chosen" },
      ] },
    { say: "The proxy leader tells all the replicas.",
      do: [
        { op: "msg", from: "l2", to: ["r1", "r2", "r3"], label: "chosen⟨i, x⟩" },
        { op: "set", id: "r1", lines: ["did x"] },
        { op: "set", id: "r2", lines: ["did x"] },
        { op: "set", id: "r3", lines: ["did x"] },
      ] },
    { say: "One replica answers the client.",
      do: [{ op: "msg", from: "r1", to: "c1", label: "result of x" }] },
    { say: "For more throughput, add proxy leaders, acceptor columns and replicas, as in MultiPaxos. Here a fourth replica appears.",
      do: [
        { op: "show", id: "r4" },
        { op: "mark", id: "r4", state: "new" },
      ] },
    { say: "Mencius can also add leaders. MultiPaxos cannot.",
      do: [
        { op: "hide", id: "P" },
        { op: "show", id: ["p4", "P4"] },
        { op: "mark", id: "r4", state: "idle" },
        { op: "mark", id: "p4", state: "new" },
        { op: "mark", id: "P4", state: "new" },
      ] },
  ],
};
export default scene;
