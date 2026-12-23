// Section 3.1, "Bottleneck": Figure 3 (f = 1) with a counter on each machine.
// A message adds 1 to its sender and 1 to its receiver.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "The messages of one command",
  grid: [3, 3],
  actors: [
    { id: "c1", kind: "client", label: "c1", at: [0, 0] },
    { id: "p1", kind: "leader", label: "p1", at: [0, 1] },
    { id: "r1", kind: "replica", label: "r1", at: [1, 1] },
    { id: "r2", kind: "replica", label: "r2", at: [2, 1] },
    { id: "a1", kind: "acceptor", label: "a1", at: [0, 2] },
    { id: "a2", kind: "acceptor", label: "a2", at: [1, 2] },
    { id: "a3", kind: "acceptor", label: "a3", at: [2, 2] },
  ],
  steps: [
    // v2: meter (all the machines but the client)
    { say: "One command, with `f = 1`. All the counters are at 0.",
      do: [
        { op: "set", id: "p1", lines: ["0 msgs"] },
        { op: "set", id: "a1", lines: ["0 msgs"] },
        { op: "set", id: "a2", lines: ["0 msgs"] },
        { op: "set", id: "a3", lines: ["0 msgs"] },
        { op: "set", id: "r1", lines: ["0 msgs"] },
        { op: "set", id: "r2", lines: ["0 msgs"] },
      ] },
    { say: "The client sends `x`. The leader is at 1.",
      do: [
        { op: "msg", from: "c1", to: "p1", label: "x" },
        { op: "set", id: "p1", lines: ["1 msg"] },
      ] },
    { say: "The leader asks `f + 1 = 2` acceptors for a vote. It is at 3.",
      do: [
        { op: "msg", from: "p1", to: ["a1", "a2"], label: "Phase2a⟨0, x⟩" },
        { op: "set", id: "p1", lines: ["3 msgs"] },
        { op: "set", id: "a1", lines: ["1 msg"] },
        { op: "set", id: "a2", lines: ["1 msg"] },
        { op: "mark", id: "a1", state: "voted" },
        { op: "mark", id: "a2", state: "voted" },
      ] },
    { say: "Two votes come back. The command is chosen, and the leader is at 5.",
      do: [
        { op: "msg", from: "a1", to: "p1", label: "Phase2b⟨0, x⟩" },
        { op: "msg", from: "a2", to: "p1", label: "Phase2b⟨0, x⟩" },
        { op: "set", id: "p1", lines: ["5 msgs"] },
        { op: "set", id: "a1", lines: ["2 msgs"] },
        { op: "set", id: "a2", lines: ["2 msgs"] },
      ] },
    { say: "The leader tells `f + 1 = 2` replicas. It ends at 7, which is `3f + 4`.",
      do: [
        { op: "msg", from: "p1", to: ["r1", "r2"], label: "chosen⟨0, x⟩" },
        { op: "set", id: "p1", lines: ["7 msgs"] },
        { op: "set", id: "r1", lines: ["1 msg"] },
        { op: "set", id: "r2", lines: ["1 msg"] },
      ] },
    { say: "One replica answers the client.",
      do: [
        { op: "msg", from: "r1", to: "c1", label: "result of x" },
        { op: "set", id: "r1", lines: ["2 msgs"] },
      ] },
    // v2: hot (p1)
    { say: "The leader handled 7 messages. No other machine handled more than 2.",
      do: [{ op: "set", id: "p1", lines: ["7 msgs", "= 3f + 4"] }] },
  ],
};
export default scene;
