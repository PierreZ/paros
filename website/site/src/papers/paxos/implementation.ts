// Paxos Made Simple, section 2.5: three processes with three roles each, their
// sets of numbers, and the write to the disk before the answer.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "Three processes, three roles each",
  grid: [3, 3],
  actors: [
    { id: "p1", kind: "proposer", label: "p1", at: [0, 0] },
    { id: "p2", kind: "proposer", label: "p2", at: [1, 0] },
    { id: "p3", kind: "proposer", label: "p3", at: [2, 0] },
    { id: "a1", kind: "acceptor", label: "a1", at: [0, 1] },
    { id: "a2", kind: "acceptor", label: "a2", at: [1, 1] },
    { id: "a3", kind: "acceptor", label: "a3", at: [2, 1] },
    { id: "l1", kind: "learner", label: "l1", at: [0, 2] }, 
    { id: "l2", kind: "learner", label: "l2", at: [1, 2] }, 
    { id: "l3", kind: "learner", label: "l3", at: [2, 2] }, 
  ],
  groups: [
    { id: "s1", title: "process 1", members: ["p1", "a1", "l1"] },
    { id: "s2", title: "process 2", members: ["p2", "a2", "l2"] },
    { id: "s3", title: "process 3", members: ["p3", "a3", "l3"] },
  ],
  steps: [
    { say: "Each process plays the three roles: proposer, acceptor and learner." },
    { say: "Each proposer has its own set of numbers. No number is in two sets.",
      do: [
        { op: "set", id: "p1", lines: ["1, 4, 7..."] },
        { op: "set", id: "p2", lines: ["2, 5, 8..."] },
        { op: "set", id: "p3", lines: ["3, 6, 9..."] },
      ] },
    { say: "Process 1 is the leader: `p1` is the distinguished proposer, and `l1` is the distinguished learner.",
      do: [
        { op: "set", id: "p1", lines: ["distinguished", "1, 4, 7..."] },
        { op: "set", id: "l1", lines: ["distinguished"] },
      ] },
    { say: "`p1` selects number 1 and writes it to its disk.",
      do: [{ op: "set", id: "p1", lines: ["distinguished", "disk: used 1"] }] },
    { say: "Then it sends its prepare requests. Each acceptor writes its promise to its disk, and no answer is sent yet.",
      do: [
        { op: "msg", from: "p1", to: ["a1", "a2", "a3"], label: "prepare 1" },
        { op: "set", id: "a1", lines: ["disk:", "promised 1"] },
        { op: "set", id: "a2", lines: ["disk:", "promised 1"] },
        { op: "set", id: "a3", lines: ["disk:", "promised 1"] },
      ] },
    { say: "Then each acceptor sends its answer with number 1. They report no proposal, so `p1` can propose its value `X`.",
      do: [
        { op: "msg", from: "a1", to: "p1", label: "promise 1, none" },
        { op: "msg", from: "a2", to: "p1", label: "promise 1, none" },
        { op: "msg", from: "a3", to: "p1", label: "promise 1, none" },
      ] },
    { say: "`p1` sends accept requests. Each acceptor accepts `(1, X)` and writes it to its disk, so `X` is chosen.",
      do: [
        { op: "msg", from: "p1", to: ["a1", "a2", "a3"], label: "accept (1, X)" },
        { op: "set", id: "a1", lines: ["disk:", "promised 1", "accepted (1,\u00a0X)"] },
        { op: "set", id: "a2", lines: ["disk:", "promised 1", "accepted (1,\u00a0X)"] },
        { op: "set", id: "a3", lines: ["disk:", "promised 1", "accepted (1,\u00a0X)"] },
        { op: "mark", id: "a1", state: "chosen" },
        { op: "mark", id: "a2", state: "chosen" },
        { op: "mark", id: "a3", state: "chosen" },
      ] },
    { say: "Then the acceptors tell `l1`, the distinguished learner.",
      do: [
        { op: "msg", from: "a1", to: "l1", label: "accepted (1, X)" },
        { op: "msg", from: "a2", to: "l1", label: "accepted (1, X)" },
        { op: "msg", from: "a3", to: "l1", label: "accepted (1, X)" },
        { op: "set", id: "l1", lines: ["distinguished", "learned X"] },
      ] },
    { say: "`l1` tells the other learners.",
      do: [
        { op: "msg", from: "l1", to: ["l2", "l3"], label: "X is chosen" },
        { op: "set", id: "l2", lines: ["learned X"] },
        { op: "set", id: "l3", lines: ["learned X"] },
      ] },
    { say: "Process 1 stops. Its three roles stop together.",
      do: [
        { op: "mark", id: "s1", state: "down" },
        { op: "mark", id: "p1", state: "down" },
        { op: "mark", id: "a1", state: "down" },
        { op: "mark", id: "l1", state: "down" },
      ] },
    { say: "Process 1 restarts and reads its disk. `a1` still has its promise and its proposal, but `l1` must ask again.",
      do: [
        { op: "mark", id: "s1", state: "idle" },
        { op: "mark", id: "p1", state: "idle" },
        { op: "mark", id: "a1", state: "chosen" },
        { op: "mark", id: "l1", state: "idle" },
        { op: "set", id: "p1", lines: ["disk: used 1"] },
        { op: "set", id: "l1", lines: ["asks again"] },
      ] },
    { say: "`p1` used number 1, so its next number is 4. It never uses 1 again.",
      do: [{ op: "set", id: "p1", lines: ["disk: used 1", "next: 4"] }] },
  ],
};
export default scene;
