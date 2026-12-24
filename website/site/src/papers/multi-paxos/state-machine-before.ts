// Paxos Made Simple, section 3, paragraphs 1 and 2: the bank example, with the
// condition broken on purpose. No Paxos runs here.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "Before: a broken rule, two orders",
  grid: [3, 2],
  actors: [
    { id: "t1", kind: "client", label: "t1", at: [0, 0] },
    { id: "t2", kind: "client", label: "t2", at: [2, 0] },
    { id: "s1", kind: "server", label: "s1", at: [0, 1] },
    { id: "s2", kind: "server", label: "s2", at: [2, 1] },
  ],
  steps: [
    { say: "This drawing breaks the rule on purpose: the two servers get the commands in two orders. Both start with 100 in account A.",
      do: [
        { op: "set", id: "s1", lines: ["A = 100"] },
        { op: "set", id: "s2", lines: ["A = 100"] },
      ] },
    { say: "Teller `t1` sends a deposit of 50, and teller `t2` sends a withdrawal of 120. Each command reaches one server first.",
      do: [
        { op: "msg", from: "t1", to: "s1", label: "deposit 50" },
        { op: "msg", from: "t2", to: "s2", label: "withdraw 120" },
      ] },
    { say: "Server `s1` executes the deposit. Server `s2` refuses the withdrawal, because 100 is not more than 120.",
      do: [
        { op: "set", id: "s1", lines: ["A = 150", "100 → 150"] },
        { op: "set", id: "s2", lines: ["A = 100", "refused"] },
      ] },
    { say: "Now the other command reaches each server.",
      do: [
        { op: "msg", from: "t2", to: "s1", label: "withdraw 120" },
        { op: "msg", from: "t1", to: "s2", label: "deposit 50" },
      ] },
    { say: "Server `s1` executes the withdrawal, because 150 is more than 120. Server `s2` executes the deposit.",
      do: [
        { op: "set", id: "s1", lines: ["A = 30", "150 → 30"] },
        { op: "set", id: "s2", lines: ["A = 150", "100 → 150"] },
      ] },
    { say: "The two servers got the same two commands. They hold two different states: 30 and 150.",
      do: [
        { op: "set", id: "s1", lines: ["A = 30", "≠ state of s2"] },
        { op: "set", id: "s2", lines: ["A = 150", "≠ state of s1"] },
      ] },
  ],
};
export default scene;
