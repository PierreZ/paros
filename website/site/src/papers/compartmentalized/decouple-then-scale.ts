// Section 1: the example of the MultiPaxos leader and the proxy leaders.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "Decouple the leader, then scale",
  grid: [4, 3],
  actors: [
    { id: "p1", kind: "leader", label: "p1", at: [0, 0] },
    { id: "p2", kind: "leader", label: "p2", at: [1, 0], hidden: true },
    { id: "r1", kind: "replica", label: "r1", at: [2, 0] },
    { id: "r2", kind: "replica", label: "r2", at: [3, 0] },
    { id: "l1", kind: "proxy-leader", label: "l1", at: [0, 1], hidden: true },
    { id: "l2", kind: "proxy-leader", label: "l2", at: [1, 1], hidden: true },
    { id: "l3", kind: "proxy-leader", label: "l3", at: [2, 1], hidden: true },
    { id: "a1", kind: "acceptor", label: "a1", at: [0, 2] },
    { id: "a2", kind: "acceptor", label: "a2", at: [1, 2] },
    { id: "a3", kind: "acceptor", label: "a3", at: [2, 2] },
  ],
  groups: [
    { id: "R", title: "replicas: then?", members: ["r1", "r2"], hidden: true },
    { id: "A", title: "acceptors: next bottleneck?", members: ["a1", "a2", "a3"], hidden: true },
  ],
  steps: [
    { say: "The leader has two jobs. It sequences the commands, and it broadcasts them.",
      do: [{ op: "set", id: "p1", lines: ["sequence", "broadcast"] }] },
    { say: "Sequencing is light: `x` gets log entry 0, `y` gets entry 1, `z` gets entry 2.",
      do: [{ op: "slots", id: "p1", cells: [{ label: "x" }, { label: "y" }, { label: "z" }] }] },
    // v2: hot (p1)
    { say: "Broadcasting is heavy: each command goes to the acceptors, their answers come back, and the command goes to the replicas.",
      do: [{ op: "msg", from: "p1", to: ["a1", "a2", "a3"], label: "x" }] },
    { do: [
        { op: "msg", from: "a1", to: "p1", label: "vote for x" },
        { op: "msg", from: "a2", to: "p1", label: "vote for x" },
        { op: "msg", from: "a3", to: "p1", label: "vote for x" },
      ] },
    { do: [{ op: "msg", from: "p1", to: ["r1", "r2"], label: "x is chosen" }] },
    { say: "A second leader is not a solution. Two sequencers can give log entry 3 to two different commands, and the protocol does not permit this.",
      do: [
        { op: "show", id: "p2" },
        { op: "slots", id: "p1", cells: [] },
        { op: "set", id: "p1", lines: ["entry 3:", "u"] },
        { op: "set", id: "p2", lines: ["entry 3:", "v"] },
      ] },
    { say: "Step 1, decouple. The broadcast job moves to a new role, the proxy leader.",
      do: [
        { op: "hide", id: "p2" },
        { op: "show", id: "l1" },
        { op: "mark", id: "l1", state: "new" },
        { op: "set", id: "p1", lines: ["sequence"] },
        { op: "set", id: "l1", lines: ["broadcast"] },
      ] },
    // v2: hot (l1)
    { say: "Now the leader has little work. But one proxy leader has all the broadcasts.",
      do: [
        { op: "msg", from: "p1", to: "l1", label: "0:x 1:y 2:z" },
        { op: "set", id: "l1", lines: ["broadcast", "x, y, z"] },
      ] },
    { say: "Step 2, scale. The broadcasts do not depend on each other, so we add proxy leaders.",
      do: [
        { op: "show", id: ["l2", "l3"] },
        { op: "mark", id: "l1", state: "idle" },
        { op: "mark", id: "l2", state: "new" },
        { op: "mark", id: "l3", state: "new" },
        { op: "set", id: "l1", lines: ["broadcast"] },
        { op: "set", id: "l2", lines: ["broadcast"] },
        { op: "set", id: "l3", lines: ["broadcast"] },
      ] },
    { say: "The leader gives each command to a different proxy leader.",
      do: [
        { op: "msg", from: "p1", to: "l1", label: "0:x" },
        { op: "msg", from: "p1", to: "l2", label: "1:y" },
        { op: "msg", from: "p1", to: "l3", label: "2:z" },
        { op: "set", id: "l1", lines: ["broadcast", "x"] },
        { op: "set", id: "l2", lines: ["broadcast", "y"] },
        { op: "set", id: "l3", lines: ["broadcast", "z"] },
      ] },
    { say: "The three broadcasts run at the same time.",
      do: [
        { op: "msg", from: "l1", to: ["a1", "a2"], label: "x" },
        { op: "msg", from: "l2", to: ["a2", "a3"], label: "y" },
        { op: "msg", from: "l3", to: ["a1", "a3"], label: "z" },
      ] },
    // v2: hot (the acceptors, then the replicas)
    { say: "When one bottleneck goes away, a different one appears: the acceptors, then the replicas. There we decouple and scale again.",
      do: [{ op: "show", id: ["A", "R"] }] },
  ],
};
export default scene;
