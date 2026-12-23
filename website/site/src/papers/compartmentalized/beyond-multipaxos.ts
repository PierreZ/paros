// Section 5 of the paper has no figure. The protocols are drawn as one box
// each.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "Decouple, then scale",
  grid: [3, 4],
  actors: [
    { id: "p1", kind: "leader", label: "p1", at: [1, 0] },
    { id: "l2", kind: "proxy-leader", label: "l2", at: [1, 1], hidden: true },
    { id: "l1", kind: "proxy-leader", label: "l1", at: [0, 1], hidden: true },
    { id: "l3", kind: "proxy-leader", label: "l3", at: [2, 1], hidden: true },
    { id: "men", kind: "log", label: "Mencius", at: [0, 2], hidden: true },
    { id: "sp", kind: "log", label: "S-Paxos", at: [2, 2], hidden: true },
    { id: "raft", kind: "log", label: "Raft", at: [0, 3], hidden: true },
    { id: "ep", kind: "log", label: "EPaxos", at: [2, 3], hidden: true },
  ],
  groups: [
    { id: "mp", title: "MultiPaxos", members: ["p1", "l2", "l1", "l3"] },
    { id: "next", title: "other work", members: ["raft", "ep"], hidden: true },
  ],
  marks: { hot: "bottleneck" },
  steps: [
    { say: "The leader of MultiPaxos does many jobs on one machine.",
      do: [
        { op: "set", id: "p1", lines: ["order", "send", "count"] },
        { op: "mark", id: "p1", state: "hot" },
      ] },
    { say: "Decouple: the leader keeps the order, and a proxy leader takes the broadcast. It sends the messages and counts the votes.",
      do: [
        { op: "show", id: "l2" },
        { op: "mark", id: "l2", state: "new" },
        { op: "mark", id: "p1", state: "idle" },
        { op: "set", id: "p1", lines: ["order"] },
        { op: "set", id: "l2", lines: ["send", "count"] },
      ] },
    { say: "Scale: add more proxy leaders.",
      do: [
        { op: "show", id: ["l1", "l3"] },
        { op: "mark", id: "l2", state: "idle" },
        { op: "mark", id: "l1", state: "new" },
        { op: "mark", id: "l3", state: "new" },
        { op: "set", id: "l1", lines: ["send", "count"] },
        { op: "set", id: "l3", lines: ["send", "count"] },
      ] },
    { say: "This was step 1 of the six steps that the paper takes on MultiPaxos. Steps 2 and 3 are acceptor grids and more replicas.",
      do: [
        { op: "mark", id: "l1", state: "idle" },
        { op: "mark", id: "l3", state: "idle" },
        { op: "title", id: "mp", title: "MultiPaxos: step 1" },
      ] },
    { say: "Steps 4 to 6 are leaderless reads, batchers and unbatchers. The drawing shows step 1 only." },
    { say: "The same two moves, decouple and scale, work on Mencius. It has more than one leader.",
      do: [
        { op: "show", id: "men" },
        { op: "mark", id: "men", state: "new" },
        { op: "set", id: "men", lines: ["decouple", "+ scale"] },
      ] },
    { say: "They also work on S-Paxos. It takes the commands out of the messages of the leader.",
      do: [
        { op: "show", id: "sp" },
        { op: "mark", id: "men", state: "idle" },
        { op: "mark", id: "sp", state: "new" },
        { op: "set", id: "sp", lines: ["decouple", "+ scale"] },
      ] },
    { say: "The authors say that they also work on Raft and EPaxos (section 5). Another paper of theirs does it for EPaxos (section 9).",
      do: [
        { op: "mark", id: "sp", state: "idle" },
        { op: "show", id: ["raft", "ep", "next"] },
      ] },
  ],
};
export default scene;
