// Section 3.6, the first optimization: matchmaking and Phase 1 in advance.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "The leader prepares before the first request",
  grid: [3, 3],
  actors: [
    { id: "c", kind: "client", label: "c1", at: [0, 0] },
    { id: "m", kind: "matchmaker", label: "all three", at: [2, 0] },
    { id: "p", kind: "proposer", label: "p1", at: [1, 1] },
    { id: "C0", kind: "acceptor", label: "all of C0", at: [0, 2] },
    { id: "C1", kind: "acceptor", label: "all of C1", at: [2, 2] },
  ],
  steps: [
    { say: "Our example: no client has sent a request. The proposer `p1` starts round 1 now.",
      do: [
        { op: "set", id: "m", lines: ["0: C0"] },
        { op: "set", id: "p", lines: ["round 1"] },
        { op: "set", id: "c", lines: ["no request"] },
      ] },
    { say: "It does the matchmaking. The message contains a configuration, not a value.",
      do: [
        { op: "msg", from: "p", to: "m", label: "MatchA(1, C1)" },
        { op: "set", id: "m", lines: ["0: C0", "1: C1"] },
      ] },
    { do: [
      { op: "msg", from: "m", to: "p", label: "MatchB(1, {(0, C0)})" },
      { op: "set", id: "p", lines: ["round 1", "H1 = {C0}"] },
    ] },
    { say: "It does Phase 1 too. This phase also uses no value of a client.",
      do: [{ op: "msg", from: "p", to: "C0", label: "Phase1A(1)" }] },
    { do: [
      { op: "msg", from: "C0", to: "p", label: "Phase1B(1, -1, null)" },
      { op: "set", id: "p", lines: ["round 1", "ready"] },
    ] },
    { say: "Now a client sends `x`. The time that the client measures starts here.",
      do: [
        { op: "msg", from: "c", to: "p", label: "x" },
        { op: "set", id: "c", lines: ["waits"] },
      ] },
    { say: "Only Phase 2 remains: one round trip to `C1`.",
      do: [
        { op: "msg", from: "p", to: "C1", label: "Phase2A(1, x)" },
        { op: "set", id: "C1", lines: ["x in 1"] },
        { op: "mark", id: "C1", state: "voted" },
      ] },
    { do: [
      { op: "msg", from: "C1", to: "p", label: "Phase2B(1)" },
      { op: "mark", id: "C1", state: "chosen" },
      { op: "set", id: "p", lines: ["round 1", "x chosen"] },
    ] },
    { say: "The client has its answer. It did not wait for the matchmakers or for Phase 1.",
      do: [
        { op: "msg", from: "p", to: "c", label: "x is chosen" },
        { op: "set", id: "c", lines: ["done"] },
      ] },
  ],
};
export default scene;
