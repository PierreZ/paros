// Figure 23 of the paper (f = 1). Before the split, a frame shows the three
// roles of one server. The next free entries (99, 100, 11) are our example.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "Mencius with a machine for each role",
  grid: [4, 3],
  actors: [
    { id: "a1", kind: "acceptor", label: "a1", at: [0, 0] },
    { id: "a2", kind: "acceptor", label: "a2", at: [1, 0] },
    { id: "a3", kind: "acceptor", label: "a3", at: [2, 0] },
    { id: "p1", kind: "leader", label: "p1", at: [0, 1] },
    { id: "p2", kind: "leader", label: "p2", at: [1, 1] },
    { id: "p3", kind: "leader", label: "p3", at: [2, 1] },
    { id: "r1", kind: "replica", label: "r1", at: [0, 2] },
    { id: "r2", kind: "replica", label: "r2", at: [1, 2] },
    { id: "r3", kind: "replica", label: "r3", at: [2, 2] },
    { id: "c1", kind: "client", label: "c1", at: [3, 2] },
  ],
  groups: [
    { id: "s1", title: "server 1", members: ["a1", "p1", "r1"] },
    { id: "s2", title: "server 2", members: ["a2", "p2", "r2"] },
    { id: "s3", title: "server 3", members: ["a3", "p3", "r3"] },
    { id: "A", title: "2f + 1 acceptors", members: ["a1", "a2", "a3"], hidden: true },
    { id: "P", title: "≥ f + 1 leaders", members: ["p1", "p2", "p3"], hidden: true },
    { id: "R", title: "f + 1 replicas", members: ["r1", "r2"], hidden: true },
  ],
  steps: [
    // v2: hot (s1, s2, s3), v2: meter (3f + 5)
    { say: "One Mencius server has three roles. It handles about `3f + 5` messages for each command that it leads: 8 when `f` is 1." },
    { say: "Decouple: each role gets its own machines. Every proposer is a leader.",
      do: [
        { op: "hide", id: ["s1", "s2", "s3", "r3"] },
        { op: "show", id: ["A", "P", "R"] },
        { op: "mark", id: "A", state: "new" },
        { op: "mark", id: "P", state: "new" },
        { op: "mark", id: "R", state: "new" },
      ] },
    { say: "The client sends `x` to any proposer.",
      do: [
        { op: "mark", id: "A", state: "idle" },
        { op: "mark", id: "P", state: "idle" },
        { op: "mark", id: "R", state: "idle" },
        { op: "msg", from: "c1", to: "p2", label: "x" },
      ] },
    { say: "Proposer `p2` gives `x` one of its log entries and sends Phase 2a to two acceptors.",
      do: [
        { op: "msg", from: "p2", to: ["a1", "a3"], label: "Phase2a⟨i, x⟩" },
        { op: "set", id: "p2", lines: ["i: x"] },
      ] },
    { say: "The two acceptors vote, so `x` is chosen.",
      do: [
        { op: "msg", from: "a1", to: "p2", label: "Phase2b⟨i, x⟩" },
        { op: "msg", from: "a3", to: "p2", label: "Phase2b⟨i, x⟩" },
        { op: "mark", id: "a1", state: "voted" },
        { op: "mark", id: "a3", state: "voted" },
        { op: "mark", id: "p2", state: "chosen" },
      ] },
    { say: "Proposer `p2` tells the replicas. They execute `x` in log order.",
      do: [
        { op: "msg", from: "p2", to: ["r1", "r2"], label: "chosen⟨i, x⟩" },
        { op: "set", id: "r1", lines: ["did x"] },
        { op: "set", id: "r2", lines: ["did x"] },
      ] },
    { say: "One replica answers the client.",
      do: [{ op: "msg", from: "r1", to: "c1", label: "result of x" }] },
    { say: "From time to time, each proposer broadcasts its next free log entry to the others.",
      do: [
        { op: "mark", id: "a1", state: "idle" },
        { op: "mark", id: "a3", state: "idle" },
        { op: "mark", id: "p2", state: "idle" },
        { op: "msg", from: "p1", to: ["p2", "p3"], label: "99" },
        { op: "msg", from: "p2", to: ["p1", "p3"], label: "100" },
        { op: "msg", from: "p3", to: ["p1", "p2"], label: "11" },
        { op: "set", id: "p1", lines: ["next: 99"] },
        { op: "set", id: "p2", lines: ["next: 100"] },
        { op: "set", id: "p3", lines: ["next: 11"] },
      ] },
    { say: "Proposer `p3` sees that it is behind. It chooses noops in its empty log entries.",
      do: [{ op: "set", id: "p3", lines: ["behind:", "noops"] }] },
    // v2: hot (P, A and R)
    { say: "Three problems stay: a proposer has two jobs, there is one group of acceptors that cannot scale, and there are too few replicas.",
      do: [
        { op: "set", id: "p1", lines: ["order,", "ask a1–a3"] },
        { op: "set", id: "p2", lines: ["order,", "ask a1–a3"] },
        { op: "set", id: "p3", lines: ["order,", "ask a1–a3"] },
        { op: "title", id: "A", title: "one group of acceptors" },
        { op: "title", id: "P", title: "two jobs" },
        { op: "title", id: "R", title: "few replicas" },
      ] },
  ],
};
export default scene;
