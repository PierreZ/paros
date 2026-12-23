// The count is ours for f = 1 and a leader that asks all the acceptors. Section 3.1 of
// the Compartmentalized Paxos paper counts the least: 3f + 4.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "The leader works for each command",
  grid: [3, 3],
  actors: [
    { id: "r1", kind: "replica", label: "r1", at: [0, 0] },
    { id: "c", kind: "client", label: "client", at: [1, 0] },
    { id: "r2", kind: "replica", label: "r2", at: [2, 0] },
    { id: "A", kind: "leader", label: "A", at: [1, 1] },
    { id: "a1", kind: "acceptor", label: "a1", at: [0, 2] },
    { id: "a2", kind: "acceptor", label: "a2", at: [1, 2] },
    { id: "a3", kind: "acceptor", label: "a3", at: [2, 2] },
  ],
  steps: [
    { say: "The leader finished Phase 1. We count the messages that each process sends or receives for one command.",
      do: [
        { op: "set", id: "A", lines: ["0 messages"] },
        { op: "set", id: "a1", lines: ["0"] },
        { op: "set", id: "a2", lines: ["0"] },
        { op: "set", id: "a3", lines: ["0"] },
        { op: "set", id: "r1", lines: ["0"] },
        { op: "set", id: "r2", lines: ["0"] },
        { op: "slots", id: "A", cells: [{ label: "1", state: "empty" }] },
      ] },
    { say: "The client sends command `x` to the leader.",
      do: [
        { op: "msg", from: "c", to: "A", label: "x" },
        { op: "set", id: "A", lines: ["1 message"] },
        { op: "slots", id: "A", cells: [{ label: "1 x", state: "pending" }] },
      ] },
    { say: "The leader sends `p2a` to each of the three acceptors.",
      do: [
        { op: "msg", from: "A", to: ["a1", "a2", "a3"], label: "p2a (0,A), 1=x" },
        { op: "set", id: "A", lines: ["4 messages"] },
        { op: "set", id: "a1", lines: ["1"] },
        { op: "set", id: "a2", lines: ["1"] },
        { op: "set", id: "a3", lines: ["1"] },
        { op: "mark", id: "a1", state: "voted" },
        { op: "mark", id: "a2", state: "voted" },
        { op: "mark", id: "a3", state: "voted" },
      ] },
    { say: "Each acceptor answers, and the leader reads each answer.",
      do: [
        { op: "msg", from: "a1", to: "A", label: "p2b (0,A), 1" },
        { op: "msg", from: "a2", to: "A", label: "p2b (0,A), 1" },
        { op: "msg", from: "a3", to: "A", label: "p2b (0,A), 1" },
        { op: "set", id: "A", lines: ["7 messages"] },
        { op: "set", id: "a1", lines: ["2"] },
        { op: "set", id: "a2", lines: ["2"] },
        { op: "set", id: "a3", lines: ["2"] },
        { op: "slots", id: "A", cells: [{ label: "1 x", state: "chosen" }] },
      ] },
    { say: "The leader sends the decision to each replica, and both replicas execute `x`.",
      do: [
        { op: "msg", from: "A", to: ["r1", "r2"], label: "decision 1=x" },
        { op: "set", id: "A", lines: ["9 messages"] },
        { op: "set", id: "r1", lines: ["1"] },
        { op: "set", id: "r2", lines: ["1"] },
        { op: "slots", id: "r1", cells: [{ label: "1 x", state: "executed" }] },
        { op: "slots", id: "r2", cells: [{ label: "1 x", state: "executed" }] },
      ] },
    { say: "One replica answers the client.",
      do: [
        { op: "msg", from: "r1", to: "c", label: "output of x" },
        { op: "set", id: "r1", lines: ["2"] },
      ] },
    { say: "This command cost the leader 9 messages, an acceptor 2, and a replica 1 or 2. If the leader asks only `f+1 = 2` acceptors, it still handles 7." },
    { say: "Now acceptor 3 fails for ever. Acceptors 1 and 2 are still a majority, but if one more acceptor fails, the cell stops.",
      do: [
        { op: "mark", id: "a3", state: "down" },
        { op: "mark", id: "a1", state: "quorum" },
        { op: "mark", id: "a2", state: "quorum" },
      ] },
    { say: "A new acceptor must take its place. The only way that we know until now is a command in the log." },
  ],
};
export default scene;
