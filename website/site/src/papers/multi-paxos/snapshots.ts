// The run is ours, from section 5.5 of "Paxos Made Live". Two servers of the cell are
// drawn; how the slots are decided is not.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "A late server gets a snapshot",
  grid: [2, 2],
  actors: [
    { id: "s1", kind: "server", label: "s1", at: [0, 0] },
    { id: "s2", kind: "server", label: "s2", at: [1, 1] },
  ],
  steps: [
    { say: "Server 1 executed slots 1 to 4, and its state is 40. Server 2 executed only slots 1 and 2, and then it stopped.",
      do: [
        { op: "set", id: "s1", lines: ["state 40"] },
        { op: "set", id: "s2", lines: ["state 30"] },
        { op: "slots", id: "s1", cells: [{ label: "1 +10", state: "executed" }, { label: "2 +20", state: "executed" }, { label: "3 -5", state: "executed" }, { label: "4 +15", state: "executed" }] },
        { op: "slots", id: "s2", cells: [{ label: "1 +10", state: "executed" }, { label: "2 +20", state: "executed" }] },
        { op: "mark", id: "s2", state: "down" },
      ] },
    { say: "Server 1 starts a snapshot. First it gets a handle, which says: slot 4, and the servers of the group.",
      do: [
        { op: "set", id: "s1", lines: ["state 40", "handle: slot 4"] },
      ] },
    { say: "Server 1 writes the snapshot of the state 40. At the same time it executes slot 5, which is not in the snapshot.",
      do: [
        { op: "set", id: "s1", lines: ["state 70", "handle: slot 4", "writes 40"] },
        { op: "slots", id: "s1", cells: [{ label: "1 +10", state: "executed" }, { label: "2 +20", state: "executed" }, { label: "3 -5", state: "executed" }, { label: "4 +15", state: "executed" }, { label: "5 +30", state: "executed" }] },
      ] },
    { say: "The snapshot is complete. Only now does server 1 delete slots 1 to 4 from its log.",
      do: [
        { op: "set", id: "s1", lines: ["state 70", "snap: 40, slot 4"] },
        { op: "slots", id: "s1", cells: [{ label: "5 +30", state: "executed" }] },
      ] },
    { say: "Server 1 executes slot 6. The log is short again.",
      do: [
        { op: "set", id: "s1", lines: ["state 60", "snap: 40, slot 4"] },
        { op: "slots", id: "s1", cells: [{ label: "5 +30", state: "executed" }, { label: "6 -10", state: "executed" }] },
      ] },
    { say: "Server 2 starts again. It reads its own log and gets its state 30 back.",
      do: [
        { op: "mark", id: "s2", state: "idle" },
      ] },
    { say: "It asks server 1 for slot 3.",
      do: [
        { op: "msg", from: "s2", to: "s1", label: "need slot 3" },
      ] },
    { say: "Server 1 does not have slot 3, so it sends the snapshot. Server 2 installs it, and its state is now the state after slot 4.",
      do: [
        { op: "msg", from: "s1", to: "s2", label: "snapshot: 40, slot 4" },
        { op: "set", id: "s2", lines: ["state 40", "snap: 40, slot 4"] },
        { op: "slots", id: "s2", cells: [{ label: "5", state: "empty" }, { label: "6", state: "empty" }] },
      ] },
    { say: "Server 2 asks for the rest of the log.",
      do: [
        { op: "msg", from: "s2", to: "s1", label: "need slot 5" },
      ] },
    { say: "Server 1 sends slots 5 and 6.",
      do: [
        { op: "msg", from: "s1", to: "s2", label: "decision 5=+30, 6=-10" },
        { op: "slots", id: "s2", cells: [{ label: "5 +30", state: "chosen" }, { label: "6 -10", state: "chosen" }] },
      ] },
    { say: "Server 2 executes slots 5 and 6. Both servers have the same state.",
      do: [
        { op: "set", id: "s2", lines: ["state 60", "snap: 40, slot 4"] },
        { op: "slots", id: "s2", cells: [{ label: "5 +30", state: "executed" }, { label: "6 -10", state: "executed" }] },
      ] },
  ],
};
export default scene;
