// Section 3.5.1, Figure 5 (a) to (d): the states of the leader.
import type { Scene } from "../../papers";

const ok = (l: string) => ({ label: l, state: "chosen" as const });
const none = { label: "", state: "empty" as const };

const scene: Scene = {
  title: "The states of the leader",
  grid: [2, 2],
  marks: { chosen: "committed, or on the disk" },
  actors: [
    { id: "sm", kind: "log", label: "state machine", at: [0, 0] },
    { id: "s1", kind: "log", label: "log", at: [0, 1] },
    { id: "snap", kind: "log", label: "snapshot", at: [1, 1] },
  ],
  groups: [
    { id: "mem", title: "memory", members: ["sm"] },
    { id: "disk", title: "disk", members: ["s1", "snap"] },
  ],
  steps: [
    { say: "Figure 5 shows only the leader. It committed and applied entry 1.",
      do: [
        { op: "slots", id: "s1", cells: [ok("1")] },
        { op: "set", id: "sm", lines: ["state after 1"] },
        { op: "set", id: "snap", lines: ["none"] },
      ] },
    { say: "(a) The leader decides to take a snapshot after entry 1. It inserts the marker `snap` into the log, `S` in the figure.",
      do: [{ op: "slots", id: "s1", cells: [ok("1"), { label: "S" }] }] },
    { say: "The marker commits. When the leader applies it, it starts a snapshot of this state in the background.",
      do: [
        { op: "msg", from: "sm", to: "snap", label: "state after 1" },
        { op: "slots", id: "s1", cells: [ok("1"), ok("S")] },
        { op: "set", id: "snap", lines: ["in progress", "state after 1"] },
      ] },
    { say: "(b) While the snapshot is in progress, the leader commits entries 2 and 3. The state in memory changes, and the state in the snapshot does not.",
      do: [
        { op: "slots", id: "s1", cells: [ok("1"), ok("S"), ok("2"), ok("3")] },
        { op: "set", id: "sm", lines: ["state after 3"] },
      ] },
    { say: "The snapshot is on the disk. This is not sufficient to delete entry 1: the leader must know that a majority has the snapshot.",
      do: [
        { op: "set", id: "snap", lines: ["state after 1"] },
        { op: "mark", id: "snap", state: "chosen" },
      ] },
    { say: "(c) The leader learns that a majority of the nodes took the snapshot. It inserts the marker `gc`, `G` in the figure.",
      do: [{ op: "slots", id: "s1", cells: [ok("1"), ok("S"), ok("2"), ok("3"), { label: "G" }] }] },
    { say: "(d) The marker `gc` commits. When a node applies it, the node garbage collects the entries that are in the snapshot.",
      do: [{ op: "slots", id: "s1", cells: [none, none, ok("2"), ok("3"), ok("G")] }] },
  ],
};
export default scene;
