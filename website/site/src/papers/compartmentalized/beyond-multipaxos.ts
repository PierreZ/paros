// Section 5 of the paper has no figure. The protocols are drawn as one box
// each, with the nearest kind of actor.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "Decouple, then scale",
  grid: [3, 4],
  actors: [
    { id: "p1", kind: "leader", label: "p1", at: [1, 0] },
    { id: "l2", kind: "proxy-leader", label: "l2", at: [1, 1], hidden: true },
    { id: "l1", kind: "proxy-leader", label: "l1", at: [0, 1], hidden: true },
    { id: "l3", kind: "proxy-leader", label: "l3", at: [2, 1], hidden: true },
    { id: "men", kind: "proposer", label: "Mencius", at: [0, 2], hidden: true },
    { id: "sp", kind: "proposer", label: "S-Paxos", at: [2, 2], hidden: true },
    { id: "raft", kind: "proposer", label: "Raft", at: [0, 3], hidden: true },
    { id: "ep", kind: "proposer", label: "EPaxos", at: [2, 3], hidden: true },
  ],
  groups: [
    { id: "mp", title: "MultiPaxos", members: ["p1", "l2", "l1", "l3"] },
    { id: "next", title: "in progress", members: ["raft", "ep"], hidden: true },
  ],
  steps: [
    // v2: hot (p1)
    { say: "The leader of MultiPaxos does many jobs on one machine.",
      do: [{ op: "set", id: "p1", lines: ["order", "send", "count"] }] },
    { say: "Decouple: each job gets its own component. A proxy leader sends the messages and counts the votes.",
      do: [
        { op: "show", id: "l2" },
        { op: "mark", id: "l2", state: "new" },
        { op: "set", id: "p1", lines: ["order"] },
        { op: "set", id: "l2", lines: ["send", "count"] },
      ] },
    { say: "Scale: add copies of the component that is now free.",
      do: [
        { op: "show", id: ["l1", "l3"] },
        { op: "mark", id: "l2", state: "idle" },
        { op: "mark", id: "l1", state: "new" },
        { op: "mark", id: "l3", state: "new" },
        { op: "set", id: "l1", lines: ["send", "count"] },
        { op: "set", id: "l3", lines: ["send", "count"] },
      ] },
    { say: "The paper takes six steps of this type on MultiPaxos. The first three are proxy leaders, acceptor grids and more replicas.",
      do: [
        { op: "mark", id: "l1", state: "idle" },
        { op: "mark", id: "l3", state: "idle" },
        { op: "title", id: "mp", title: "MultiPaxos: steps 1 to 3" },
      ] },
    { say: "The next three are leaderless reads, batchers and unbatchers.",
      do: [{ op: "title", id: "mp", title: "MultiPaxos: steps 1 to 6" }] },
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
    { say: "The authors say that they also work on Raft and EPaxos.",
      do: [
        { op: "mark", id: "sp", state: "idle" },
        { op: "show", id: ["raft", "ep", "next"] },
      ] },
  ],
};
export default scene;
