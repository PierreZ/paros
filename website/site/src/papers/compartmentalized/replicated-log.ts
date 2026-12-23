// Figure 2 of the paper, with two replicas and the leader that tells them.
// The state `executed` of a log entry says that the replica executed the command.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "A log with a hole",
  grid: [3, 2],
  actors: [
    { id: "p1", kind: "leader", label: "p1", at: [1, 0] },
    { id: "r1", kind: "replica", label: "r1", at: [0, 1] },
    { id: "r2", kind: "replica", label: "r2", at: [2, 1] },
  ],
  steps: [
    { say: "At time 0 no command is chosen. The log is empty, and both replicas have the same first state.",
      do: [
        { op: "slots", id: "p1", cells: [{ label: "0", state: "empty" }, { label: "1", state: "empty" }, { label: "2", state: "empty" }] },
        { op: "slots", id: "r1", cells: [{ label: "0", state: "empty" }, { label: "1", state: "empty" }, { label: "2", state: "empty" }] },
        { op: "slots", id: "r2", cells: [{ label: "0", state: "empty" }, { label: "1", state: "empty" }, { label: "2", state: "empty" }] },
        { op: "set", id: "p1", lines: ["chosen:"] },
        { op: "set", id: "r1", lines: ["executed: –"] },
        { op: "set", id: "r2", lines: ["executed: –"] },
      ] },
    { say: "At time 1 the command `x` is chosen in log entry 0, and the replicas learn it. The paper gives this message no name: these drawings write `chosen⟨i, x⟩`.",
      do: [
        { op: "msg", from: "p1", to: ["r1", "r2"], label: "chosen⟨0, x⟩" },
        { op: "slots", id: "p1", cells: [{ label: "x", state: "chosen" }, { label: "1", state: "empty" }, { label: "2", state: "empty" }] },
        { op: "slots", id: "r1", cells: [{ label: "x", state: "chosen" }, { label: "1", state: "empty" }, { label: "2", state: "empty" }] },
        { op: "slots", id: "r2", cells: [{ label: "x", state: "chosen" }, { label: "1", state: "empty" }, { label: "2", state: "empty" }] },
      ] },
    { say: "No entry is below entry 0, so both replicas execute `x` now. The mark `»` shows a command that a replica executed.",
      do: [
        { op: "slots", id: "r1", cells: [{ label: "x", state: "executed" }, { label: "1", state: "empty" }, { label: "2", state: "empty" }] },
        { op: "slots", id: "r2", cells: [{ label: "x", state: "executed" }, { label: "1", state: "empty" }, { label: "2", state: "empty" }] },
        { op: "set", id: "r1", lines: ["executed: x"] },
        { op: "set", id: "r2", lines: ["executed: x"] },
      ] },
    { say: "At time 2 the command `z` is chosen in entry 2, but entry 1 is still empty.",
      do: [
        { op: "msg", from: "p1", to: ["r1", "r2"], label: "chosen⟨2, z⟩" },
        { op: "slots", id: "p1", cells: [{ label: "x", state: "chosen" }, { label: "1", state: "empty" }, { label: "z", state: "chosen" }] },
        { op: "slots", id: "r1", cells: [{ label: "x", state: "executed" }, { label: "1", state: "empty" }, { label: "z", state: "chosen" }] },
        { op: "slots", id: "r2", cells: [{ label: "x", state: "executed" }, { label: "1", state: "empty" }, { label: "z", state: "chosen" }] },
      ] },
    { say: "Entry 1 is a hole. The replicas must not execute `z`: they wait for entry 1.",
      do: [
        { op: "slots", id: "r1", cells: [{ label: "x", state: "executed" }, { label: "?", state: "hole" }, { label: "z", state: "chosen" }] },
        { op: "slots", id: "r2", cells: [{ label: "x", state: "executed" }, { label: "?", state: "hole" }, { label: "z", state: "chosen" }] },
        { op: "set", id: "r1", lines: ["executed: x", "waits"] },
        { op: "set", id: "r2", lines: ["executed: x", "waits"] },
      ] },
    { say: "At time 3 the command `y` is chosen in entry 1. The hole is closed.",
      do: [
        { op: "msg", from: "p1", to: ["r1", "r2"], label: "chosen⟨1, y⟩" },
        { op: "slots", id: "p1", cells: [{ label: "x", state: "chosen" }, { label: "y", state: "chosen" }, { label: "z", state: "chosen" }] },
        { op: "slots", id: "r1", cells: [{ label: "x", state: "executed" }, { label: "y", state: "chosen" }, { label: "z", state: "chosen" }] },
        { op: "slots", id: "r2", cells: [{ label: "x", state: "executed" }, { label: "y", state: "chosen" }, { label: "z", state: "chosen" }] },
        { op: "set", id: "r1", lines: ["executed: x"] },
        { op: "set", id: "r2", lines: ["executed: x"] },
      ] },
    { say: "Both replicas execute `y`, then `z`. They executed `x`, `y`, `z` in this order, so they are in the same state.",
      do: [
        { op: "slots", id: "r1", cells: [{ label: "x", state: "executed" }, { label: "y", state: "executed" }, { label: "z", state: "executed" }] },
        { op: "slots", id: "r2", cells: [{ label: "x", state: "executed" }, { label: "y", state: "executed" }, { label: "z", state: "executed" }] },
        { op: "set", id: "r1", lines: ["executed:", "x y z"] },
        { op: "set", id: "r2", lines: ["executed:", "x y z"] },
      ] },
  ],
};
export default scene;
