// Figure 1 of the paper (f = 1), with the same machines.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "Paxos chooses x",
  grid: [3, 3],
  actors: [
    { id: "c1", kind: "client", label: "c1", at: [0, 0] },
    { id: "c2", kind: "client", label: "c2", at: [1, 0] },
    { id: "c3", kind: "client", label: "c3", at: [2, 0] },
    { id: "p1", kind: "proposer", label: "p1", at: [0, 1] },
    { id: "p2", kind: "proposer", label: "p2", at: [2, 1] },
    { id: "a1", kind: "acceptor", label: "a1", at: [0, 2] },
    { id: "a2", kind: "acceptor", label: "a2", at: [1, 2] },
    { id: "a3", kind: "acceptor", label: "a3", at: [2, 2] },
  ],
  marks: { chosen: "knows that x is chosen" },
  steps: [
    { say: "With `f = 1` there are two proposers and three acceptors. A majority is 2 of 3.",
      do: [
        { op: "set", id: "a1", lines: ["no vote"] },
        { op: "set", id: "a2", lines: ["no vote"] },
        { op: "set", id: "a3", lines: ["no vote"] },
      ] },
    { say: "Client `c1` has the value `x`. It sends `x` to a proposer, `p1`.",
      do: [{ op: "msg", from: "c1", to: "p1", label: "x" }] },
    { say: "Phase 1. `p1` asks a majority: did you vote before?",
      do: [
        { op: "msg", from: "p1", to: ["a1", "a2"], label: "Phase1a" },
        { op: "set", id: "p1", lines: ["Phase 1"] },
      ] },
    { say: "Both acceptors answer. They have no old vote, so `p1` is free to propose `x`.",
      do: [
        { op: "msg", from: "a1", to: "p1", label: "Phase1b" },
        { op: "msg", from: "a2", to: "p1", label: "Phase1b" },
        { op: "set", id: "p1", lines: ["Phase 1:", "2 of 3"] },
        { op: "lit", set: "Q", ids: ["a1", "a2"], title: "majority that answered Phase 1" },
      ] },
    { say: "Phase 2. `p1` asks the acceptors to vote for `x`.",
      do: [
        { op: "msg", from: "p1", to: ["a1", "a2"], label: "Phase2a⟨x⟩" },
        { op: "mark", id: "a1", state: "voted" },
        { op: "mark", id: "a2", state: "voted" },
        { op: "set", id: "a1", lines: ["x"] },
        { op: "set", id: "a2", lines: ["x"] },
        { op: "set", id: "p1", lines: ["Phase 2"] },
        { op: "lit", set: "Q", ids: null },
      ] },
    { say: "Both acceptors voted, and they answer. That is a majority, so `x` is chosen.",
      do: [
        { op: "msg", from: "a1", to: "p1", label: "Phase2b⟨x⟩" },
        { op: "msg", from: "a2", to: "p1", label: "Phase2b⟨x⟩" },
        { op: "mark", id: "p1", state: "chosen" },
        { op: "set", id: "p1", lines: ["Phase 2:", "2 of 3"] },
        { op: "lit", set: "Q", ids: ["a1", "a2"], title: "majority that voted for x" },
      ] },
    { say: "`p1` tells the client. The acceptor `a3` did nothing: even if it is down, `x` is chosen.",
      do: [
        { op: "msg", from: "p1", to: "c1", label: "x is chosen" },
        { op: "mark", id: "c1", state: "chosen" },
      ] },
  ],
};
export default scene;
