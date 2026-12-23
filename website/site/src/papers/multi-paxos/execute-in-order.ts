// The run is ours. It follows Figure 1 of "Paxos Made Moderately Complex" step by step.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "One command in two slots",
  grid: [3, 3],
  actors: [
    { id: "c1", kind: "client", label: "c1", at: [0, 0] },
    { id: "c2", kind: "client", label: "c2", at: [2, 0] },
    { id: "r1", kind: "replica", label: "r1", at: [0, 1] },
    { id: "r2", kind: "replica", label: "r2", at: [2, 1] },
    { id: "l", kind: "leader", label: "leader", at: [1, 2] },
  ],
  steps: [
    { say: "Both replicas executed slots 1 and 2. The balance is 100, and slot 3 is next.",
      do: [
        { op: "set", id: "r1", lines: ["balance 100", "next slot 3"] },
        { op: "set", id: "r2", lines: ["balance 100", "next slot 3"] },
        { op: "slots", id: "r1", cells: [{ label: "3", state: "empty" }, { label: "4", state: "empty" }, { label: "5", state: "empty" }] },
        { op: "slots", id: "r2", cells: [{ label: "3", state: "empty" }, { label: "4", state: "empty" }, { label: "5", state: "empty" }] },
      ] },
    { say: "Client 1 sends `x`, a deposit of 50. Client 2 sends `y`, a withdrawal of 120.",
      do: [
        { op: "msg", from: "c1", to: "r1", label: "x: deposit 50" },
        { op: "msg", from: "c2", to: "r2", label: "y: withdraw 120" },
        { op: "slots", id: "r1", cells: [{ label: "3 x", state: "pending" }, { label: "4", state: "empty" }, { label: "5", state: "empty" }] },
        { op: "slots", id: "r2", cells: [{ label: "3 y", state: "pending" }, { label: "4", state: "empty" }, { label: "5", state: "empty" }] },
      ] },
    { say: "The other copy of each command arrives later. So the two replicas want a different order.",
      do: [
        { op: "msg", from: "c2", to: "r1", label: "y: withdraw 120" },
        { op: "msg", from: "c1", to: "r2", label: "x: deposit 50" },
        { op: "slots", id: "r1", cells: [{ label: "3 x", state: "pending" }, { label: "4 y", state: "pending" }, { label: "5", state: "empty" }] },
        { op: "slots", id: "r2", cells: [{ label: "3 y", state: "pending" }, { label: "4 x", state: "pending" }, { label: "5", state: "empty" }] },
      ] },
    { say: "For slot 3, the leader first gets `x`, and then `y`. It keeps `x`.",
      do: [
        { op: "msg", from: "r1", to: "l", label: "propose 3=x" },
        { op: "msg", from: "r2", to: "l", label: "propose 3=y" },
        { op: "slots", id: "l", cells: [{ label: "3 x", state: "pending" }, { label: "4", state: "empty" }, { label: "5", state: "empty" }] },
      ] },
    { say: "For slot 4, the leader first gets `x` from replica 2, and then `y`. So `x` is now proposed in two slots.",
      do: [
        { op: "msg", from: "r2", to: "l", label: "propose 4=x" },
        { op: "msg", from: "r1", to: "l", label: "propose 4=y" },
        { op: "slots", id: "l", cells: [{ label: "3 x", state: "pending" }, { label: "4 x", state: "pending" }, { label: "5", state: "empty" }] },
      ] },
    { say: "Slot 3 is decided (Phase 2 is not drawn). Both replicas get the decision and execute `x`.",
      do: [
        { op: "msg", from: "l", to: ["r1", "r2"], label: "decision 3=x" },
        { op: "slots", id: "l", cells: [{ label: "3 x", state: "chosen" }, { label: "4 x", state: "pending" }, { label: "5", state: "empty" }] },
        { op: "set", id: "r1", lines: ["balance 150", "next slot 4"] },
        { op: "set", id: "r2", lines: ["balance 150", "next slot 4"] },
        { op: "slots", id: "r1", cells: [{ label: "3 x", state: "executed" }, { label: "4 y", state: "pending" }, { label: "5", state: "empty" }] },
        { op: "slots", id: "r2", cells: [{ label: "3 x", state: "executed" }, { label: "4 x", state: "pending" }, { label: "5", state: "empty" }] },
      ] },
    { say: "Replica 2 wanted `y` in slot 3 and lost. It proposes `y` again, for slot 5.",
      do: [
        { op: "msg", from: "r2", to: "l", label: "propose 5=y" },
        { op: "slots", id: "r2", cells: [{ label: "3 x", state: "executed" }, { label: "4 x", state: "pending" }, { label: "5 y", state: "pending" }] },
        { op: "slots", id: "l", cells: [{ label: "3 x", state: "chosen" }, { label: "4 x", state: "pending" }, { label: "5 y", state: "pending" }] },
      ] },
    { say: "Slot 4 is decided, but the message to replica 1 is slow. Replica 2 already executed `x`, so it passes slot 4 (–) and changes nothing.",
      do: [
        { op: "msg", from: "l", to: "r2", label: "decision 4=x" },
        { op: "slots", id: "l", cells: [{ label: "3 x", state: "chosen" }, { label: "4 x", state: "chosen" }, { label: "5 y", state: "pending" }] },
        { op: "set", id: "r2", lines: ["balance 150", "next slot 5"] },
        { op: "slots", id: "r2", cells: [{ label: "3 x", state: "executed" }, { label: "4 x –", state: "chosen" }, { label: "5 y", state: "pending" }] },
      ] },
    { say: "Slot 5 is decided. Replica 2 executes `y`, but replica 1 must wait, because it does not know slot 4.",
      do: [
        { op: "msg", from: "l", to: ["r1", "r2"], label: "decision 5=y" },
        { op: "slots", id: "l", cells: [{ label: "3 x", state: "chosen" }, { label: "4 x", state: "chosen" }, { label: "5 y", state: "chosen" }] },
        { op: "set", id: "r2", lines: ["balance 30", "next slot 6"] },
        { op: "slots", id: "r2", cells: [{ label: "3 x", state: "executed" }, { label: "4 x –", state: "chosen" }, { label: "5 y", state: "executed" }] },
        { op: "set", id: "r1", lines: ["balance 150", "next slot 4", "5 waits for 4"] },
        { op: "slots", id: "r1", cells: [{ label: "3 x", state: "executed" }, { label: "4 y", state: "pending" }, { label: "5 y", state: "chosen" }] },
      ] },
    { say: "The decision for slot 4 arrives. Replica 1 passes slot 4, then it executes `y`.",
      do: [
        { op: "msg", from: "l", to: "r1", label: "decision 4=x" },
        { op: "set", id: "r1", lines: ["balance 30", "next slot 6"] },
        { op: "slots", id: "r1", cells: [{ label: "3 x", state: "executed" }, { label: "4 x –", state: "chosen" }, { label: "5 y", state: "executed" }] },
      ] },
    { say: "Both replicas have the same state. Command `x` was decided two times and executed one time." },
  ],
};
export default scene;
