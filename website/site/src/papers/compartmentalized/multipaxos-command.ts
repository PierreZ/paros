// Figure 3 of the paper (f = 1), with the same machines. The replicas are
// beside the proposers, so that no message crosses a row.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "MultiPaxos chooses two commands",
  grid: [4, 3],
  actors: [
    { id: "c1", kind: "client", label: "c1", at: [0, 0] },
    { id: "c2", kind: "client", label: "c2", at: [1, 0] },
    { id: "c3", kind: "client", label: "c3", at: [2, 0] },
    { id: "p1", kind: "leader", label: "p1", at: [0, 1] },
    { id: "p2", kind: "proposer", label: "p2", at: [1, 1] },
    { id: "r1", kind: "replica", label: "r1", at: [2, 1] },
    { id: "r2", kind: "replica", label: "r2", at: [3, 1] },
    { id: "a1", kind: "acceptor", label: "a1", at: [0, 2] },
    { id: "a2", kind: "acceptor", label: "a2", at: [1, 2] },
    { id: "a3", kind: "acceptor", label: "a3", at: [2, 2] },
  ],
  steps: [
    { say: "`p1` is the leader. It ran Phase 1 once, for every log entry.",
      do: [
        { op: "set", id: "p1", lines: ["next: 0"] },
        { op: "slots", id: "r1", cells: [{ label: "0", state: "empty" }, { label: "1", state: "empty" }] },
        { op: "slots", id: "r2", cells: [{ label: "0", state: "empty" }, { label: "1", state: "empty" }] },
      ] },
    { say: "Client `c1` sends the command `x` to the leader.",
      do: [{ op: "msg", from: "c1", to: "p1", label: "x" }] },
    { say: "The leader gives `x` log entry 0, and asks a majority for their votes, with `Phase2a`.",
      do: [
        { op: "msg", from: "p1", to: ["a1", "a2"], label: "Phase2a⟨0, x⟩" },
        { op: "set", id: "p1", lines: ["next: 1"] },
        { op: "mark", id: "a1", state: "voted" },
        { op: "mark", id: "a2", state: "voted" },
        { op: "set", id: "a1", lines: ["0:x"] },
        { op: "set", id: "a2", lines: ["0:x"] },
      ] },
    { say: "Two acceptors vote, with `Phase2b`. Two of three is a majority, so `x` is chosen in entry 0.",
      do: [
        { op: "msg", from: "a1", to: "p1", label: "Phase2b⟨0, x⟩" },
        { op: "msg", from: "a2", to: "p1", label: "Phase2b⟨0, x⟩" },
        { op: "set", id: "p1", lines: ["next: 1", "0:x ✓"] },
        { op: "lit", set: "M", ids: ["a1", "a2"], title: "majority: 2 of 3" },
      ] },
    { say: "The leader tells every replica. Both replicas put `x` in their logs and execute it.",
      do: [
        { op: "msg", from: "p1", to: ["r1", "r2"], label: "chosen⟨0, x⟩" },
        { op: "slots", id: "r1", cells: [{ label: "x", state: "executed" }, { label: "1", state: "empty" }] },
        { op: "slots", id: "r2", cells: [{ label: "x", state: "executed" }, { label: "1", state: "empty" }] },
      ] },
    { say: "Both replicas executed `x`, but only `r1` sends the result.",
      do: [{ op: "msg", from: "r1", to: "c1", label: "result of x" }, { op: "lit", set: "M", ids: null }] },
    { say: "The next command, `y`, gets entry 1. It needs no Phase 1.",
      do: [{ op: "msg", from: "c3", to: "p1", label: "y" }] },
    { do: [
        { op: "msg", from: "p1", to: ["a1", "a2"], label: "Phase2a⟨1, y⟩" },
        { op: "set", id: "p1", lines: ["next: 2", "0:x ✓"] },
        { op: "set", id: "a1", lines: ["0:x 1:y"] },
        { op: "set", id: "a2", lines: ["0:x 1:y"] },
      ] },
    { do: [
        { op: "msg", from: "a1", to: "p1", label: "Phase2b⟨1, y⟩" },
        { op: "msg", from: "a2", to: "p1", label: "Phase2b⟨1, y⟩" },
        { op: "set", id: "p1", lines: ["next: 2", "0:x ✓", "1:y ✓"] },
        { op: "lit", set: "M", ids: ["a1", "a2"], title: "majority: 2 of 3" },
      ] },
    { do: [
        { op: "msg", from: "p1", to: ["r1", "r2"], label: "chosen⟨1, y⟩" },
        { op: "slots", id: "r1", cells: [{ label: "x", state: "executed" }, { label: "y", state: "executed" }] },
        { op: "slots", id: "r2", cells: [{ label: "x", state: "executed" }, { label: "y", state: "executed" }] },
      ] },
    { say: "Now it is the turn of `r2`: it sends the result of `y`.",
      do: [{ op: "msg", from: "r2", to: "c3", label: "result of y" }] },
  ],
};
export default scene;
