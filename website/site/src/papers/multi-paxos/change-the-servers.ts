// Paxos Made Simple, section 3, paragraph 14: the set of servers is a part of the
// state, and instance i + alpha uses the set after command i. Here alpha = 3.
// Server s3 is on the left, so that each set is one row of neighbours.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "Server s4 replaces server s3",
  marks: { quorum: "majority" },
  grid: [4, 2],
  actors: [
    { id: "l", kind: "leader", label: "leader", at: [1, 0] },
    { id: "s3", kind: "server", label: "s3", at: [0, 1] },
    { id: "s1", kind: "server", label: "s1", at: [1, 1] },
    { id: "s2", kind: "server", label: "s2", at: [2, 1] },
    { id: "s4", kind: "server", label: "s4", at: [3, 1] },
  ],
  groups: [
    { id: "old", title: "old set", members: ["s3", "s1", "s2"] },
    { id: "new", title: "new set", members: ["s1", "s2", "s4"], hidden: true },
  ],
  steps: [
    { say: "The state says that the servers are `s1`, `s2` and `s3`. Alpha is 3, and commands 1 to 4 are executed (»).",
      do: [
        { op: "set", id: "s1", lines: ["promised 1"] },
        { op: "set", id: "s2", lines: ["promised 1"] },
        { op: "set", id: "s3", lines: ["promised 1"] },
        { op: "set", id: "s4", lines: ["no promise"] },
        { op: "set", id: "l", lines: ["set: s1 s2 s3", "alpha = 3"] },
        { op: "slots", id: "l", cells: [{ label: "4 w", state: "executed" }, { label: "5", state: "empty" }, { label: "6", state: "empty" }, { label: "7", state: "empty" }, { label: "8", state: "empty" }] },
      ] },
    { say: "Command 5 is a normal command that changes the state: the new servers are `s1`, `s2` and `s4`.",
      do: [
        { op: "msg", from: "l", to: ["s1", "s2", "s3"], label: "accept 1, 5=set s1 s2 s4" },
        { op: "set", id: "s1", lines: ["promised 1", "5=set (1)"] },
        { op: "set", id: "s2", lines: ["promised 1", "5=set (1)"] },
        { op: "set", id: "s3", lines: ["promised 1", "5=set (1)"] },
        { op: "slots", id: "l", cells: [{ label: "4 w", state: "executed" }, { label: "5 set", state: "pending" }, { label: "6", state: "empty" }, { label: "7", state: "empty" }, { label: "8", state: "empty" }] },
      ] },
    { say: "The leader does not wait. Instances 6 and 7 use the sets after commands 3 and 4, and both are the old set.",
      do: [
        { op: "msg", from: "l", to: ["s1", "s2", "s3"], label: "accept 1, 6=x, 7=y" },
        { op: "set", id: "s1", lines: ["5=set (1)", "6=x (1)", "7=y (1)"] },
        { op: "set", id: "s2", lines: ["5=set (1)", "6=x (1)", "7=y (1)"] },
        { op: "set", id: "s3", lines: ["5=set (1)", "6=x (1)", "7=y (1)"] },
        { op: "slots", id: "l", cells: [{ label: "4 w", state: "executed" }, { label: "5 set", state: "pending" }, { label: "6 x", state: "pending" }, { label: "7 y", state: "pending" }, { label: "8", state: "empty" }] },
      ] },
    { say: "The leader cannot start instance 8. Its set is in the state after command 5, and command 5 is not executed.",
      do: [
        { op: "set", id: "l", lines: ["set: s1 s2 s3", "alpha = 3", "8 waits for 5"] },
      ] },
    { say: "Servers `s1` and `s2` are a majority of the old set, so command 5 is chosen. The leader executes it, and the state has the new set.",
      do: [
        { op: "msg", from: "s1", to: "l", label: "accepted 1, inst 5" },
        { op: "msg", from: "s2", to: "l", label: "accepted 1, inst 5" },
        { op: "mark", id: "s1", state: "quorum" },
        { op: "mark", id: "s2", state: "quorum" },
        { op: "set", id: "l", lines: ["set: s1 s2 s4", "from instance 8"] },
        { op: "show", id: "new" },
        { op: "slots", id: "l", cells: [{ label: "4 w", state: "executed" }, { label: "5 set", state: "executed" }, { label: "6 x", state: "pending" }, { label: "7 y", state: "pending" }, { label: "8", state: "empty" }] },
      ] },
    { say: "Servers `s2` and `s3` are a majority of the old set, so commands 6 and 7 are chosen. The leader executes them.",
      do: [
        { op: "msg", from: "s2", to: "l", label: "accepted 1, inst 6, 7" },
        { op: "msg", from: "s3", to: "l", label: "accepted 1, inst 6, 7" },
        { op: "mark", id: "s1", state: "idle" },
        { op: "mark", id: "s3", state: "quorum" },
        { op: "slots", id: "l", cells: [{ label: "4 w", state: "executed" }, { label: "5 set", state: "executed" }, { label: "6 x", state: "executed" }, { label: "7 y", state: "executed" }, { label: "8", state: "empty" }] },
      ] },
    { say: "Instance 8 uses the new set. The old promises of `s1` and `s2` are a majority of it, so the leader sends `z` with number 1.",
      do: [
        { op: "msg", from: "l", to: ["s1", "s2", "s4"], label: "accept 1, 8=z" },
        { op: "mark", id: "s2", state: "idle" },
        { op: "mark", id: "s3", state: "idle" },
        { op: "set", id: "s1", lines: ["promised 1", "8=z (1)"] },
        { op: "set", id: "s2", lines: ["promised 1", "8=z (1)"] },
        { op: "set", id: "s3", lines: ["promised 1"] },
        { op: "set", id: "s4", lines: ["8=z (1)"] },
        { op: "mark", id: "s4", state: "new" },
        { op: "slots", id: "l", cells: [{ label: "4 w", state: "executed" }, { label: "5 set", state: "executed" }, { label: "6 x", state: "executed" }, { label: "7 y", state: "executed" }, { label: "8 z", state: "pending" }] },
      ] },
    { say: "Servers `s2` and `s4` are a majority of the new set. Command 8 is chosen.",
      do: [
        { op: "msg", from: "s2", to: "l", label: "accepted 1, inst 8" },
        { op: "msg", from: "s4", to: "l", label: "accepted 1, inst 8" },
        { op: "mark", id: "s2", state: "quorum" },
        { op: "mark", id: "s4", state: "quorum" },
        { op: "slots", id: "l", cells: [{ label: "4 w", state: "executed" }, { label: "5 set", state: "executed" }, { label: "6 x", state: "executed" }, { label: "7 y", state: "executed" }, { label: "8 z", state: "chosen" }] },
      ] },
    { say: "Only the new set runs instance 8 and later. Server `s3` has no work there.",
      do: [
        { op: "hide", id: "old" },
        { op: "mark", id: "s2", state: "idle" },
        { op: "mark", id: "s4", state: "idle" },
      ] },
  ],
};
export default scene;
