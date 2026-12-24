// Paxos Made Simple, section 3, paragraphs 1 and 2: the same bank with three
// servers that execute one sequence. The next page shows how it is made.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "After: one order, one state",
  grid: [3, 2],
  actors: [
    { id: "t", kind: "client", label: "teller", at: [1, 0] },
    { id: "s1", kind: "server", label: "s1", at: [0, 1] },
    { id: "s2", kind: "server", label: "s2", at: [1, 1] },
    { id: "s3", kind: "server", label: "s3", at: [2, 1] },
  ],
  steps: [
    { say: "Three servers start in the same state, and they hold the same sequence. Command 1 is a deposit of 50, and command 2 is a withdrawal of 120.",
      do: [
        { op: "set", id: "s1", lines: ["A = 100"] },
        { op: "set", id: "s2", lines: ["A = 100"] },
        { op: "set", id: "s3", lines: ["A = 100"] },
        { op: "slots", id: "s1", cells: [{ label: "1 +50", state: "chosen" }, { label: "2 -120", state: "chosen" }] },
        { op: "slots", id: "s2", cells: [{ label: "1 +50", state: "chosen" }, { label: "2 -120", state: "chosen" }] },
        { op: "slots", id: "s3", cells: [{ label: "1 +50", state: "chosen" }, { label: "2 -120", state: "chosen" }] },
      ] },
    { say: "Each server executes command 1, and its log shows ». Each one gets the same new state and the same output.",
      do: [
        { op: "set", id: "s1", lines: ["A = 150", "100 → 150"] },
        { op: "set", id: "s2", lines: ["A = 150", "100 → 150"] },
        { op: "set", id: "s3", lines: ["A = 150", "100 → 150"] },
        { op: "slots", id: "s1", cells: [{ label: "1 +50", state: "executed" }, { label: "2 -120", state: "chosen" }] },
        { op: "slots", id: "s2", cells: [{ label: "1 +50", state: "executed" }, { label: "2 -120", state: "chosen" }] },
        { op: "slots", id: "s3", cells: [{ label: "1 +50", state: "executed" }, { label: "2 -120", state: "chosen" }] },
      ] },
    { say: "Servers `s1` and `s2` execute command 2. Server `s3` is slower.",
      do: [
        { op: "set", id: "s1", lines: ["A = 30", "150 → 30"] },
        { op: "set", id: "s2", lines: ["A = 30", "150 → 30"] },
        { op: "slots", id: "s1", cells: [{ label: "1 +50", state: "executed" }, { label: "2 -120", state: "executed" }] },
        { op: "slots", id: "s2", cells: [{ label: "1 +50", state: "executed" }, { label: "2 -120", state: "executed" }] },
      ] },
    { say: "Server `s1` stops before it answers the teller.",
      do: [
        { op: "mark", id: "s1", state: "down" },
      ] },
    { say: "The teller uses the output of server `s2`. It is the output that server `s1` had.",
      do: [
        { op: "msg", from: "s2", to: "t", label: "150 → 30" },
        { op: "set", id: "t", lines: ["150 → 30"] },
      ] },
    { say: "Server `s3` executes command 2 later. It gets the same state as `s2`.",
      do: [
        { op: "set", id: "s3", lines: ["A = 30", "150 → 30"] },
        { op: "slots", id: "s3", cells: [{ label: "1 +50", state: "executed" }, { label: "2 -120", state: "executed" }] },
      ] },
  ],
};
export default scene;
