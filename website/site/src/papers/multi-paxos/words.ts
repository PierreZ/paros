// One command in the normal case. Each label has two names of one message: first the
// name in paros, then the name in a paper.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "Two names for each message",
  grid: [3, 3],
  actors: [
    { id: "r1", kind: "replica", label: "r1", at: [0, 0] },
    { id: "c", kind: "client", label: "client", at: [1, 0] },
    { id: "r2", kind: "replica", label: "r2", at: [2, 0] },
    { id: "l", kind: "leader", label: "leader", at: [1, 1] },
    { id: "a1", kind: "acceptor", label: "a1", at: [0, 2] },
    { id: "a2", kind: "acceptor", label: "a2", at: [1, 2] },
    { id: "a3", kind: "acceptor", label: "a3", at: [2, 2] },
  ],
  steps: [
    { say: "The leader finished Phase 1. A client sends it a command, and the leader gives it instance 1, also named slot 1.",
      do: [
        { op: "msg", from: "c", to: "l", label: "command x" },
        { op: "set", id: "l", lines: ["instance 1", "= slot 1"] },
        { op: "slots", id: "l", cells: [{ label: "x", state: "pending" }] },
      ] },
    { say: "The leader proposes `x`. This message is an accept request, `Accept` in paros and `Phase2a` in the later papers.",
      do: [
        { op: "msg", from: "l", to: ["a1", "a2", "a3"], label: "Accept / Phase2a" },
        { op: "set", id: "a1", lines: ["x accepted", "= voted for x"] },
        { op: "set", id: "a2", lines: ["x accepted", "= voted for x"] },
        { op: "set", id: "a3", lines: ["x accepted", "= voted for x"] },
        { op: "mark", id: "a1", state: "voted" },
        { op: "mark", id: "a2", state: "voted" },
        { op: "mark", id: "a3", state: "voted" },
      ] },
    { say: "Each acceptor that accepts `x`, or votes for `x`, sends its answer.",
      do: [
        { op: "msg", from: "a1", to: "l", label: "Accepted / Phase2b" },
        { op: "msg", from: "a2", to: "l", label: "Accepted / Phase2b" },
        { op: "msg", from: "a3", to: "l", label: "Accepted / Phase2b" },
        { op: "slots", id: "l", cells: [{ label: "x", state: "chosen" }] },
      ] },
    { say: "A majority answered, so `x` is chosen: PMMC also says decided. The leader tells the replicas, which are learners.",
      do: [
        { op: "msg", from: "l", to: ["r1", "r2"], label: "Commit / decision" },
        { op: "slots", id: "r1", cells: [{ label: "x", state: "chosen" }] },
        { op: "slots", id: "r2", cells: [{ label: "x", state: "chosen" }] },
      ] },
  ],
};
export default scene;
