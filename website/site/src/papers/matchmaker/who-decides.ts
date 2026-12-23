// Sections 2.3, 4.2 and 4.3: with 2f+1 acceptors (f = 1) a lost acceptor forces
// nothing, and the new configuration comes from outside.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "2f+1 = 3 acceptors, and one is lost",
  grid: [4, 2],
  actors: [
    { id: "op", kind: "log", label: "admin", at: [0, 0] },
    { id: "p", kind: "leader", label: "p1", at: [1, 0] },
    { id: "m", kind: "matchmaker", label: "all", at: [3, 0] },
    { id: "a1", kind: "acceptor", label: "a1", at: [0, 1] },
    { id: "a2", kind: "acceptor", label: "a2", at: [1, 1] },
    { id: "a3", kind: "acceptor", label: "a3", at: [2, 1] },
    { id: "a4", kind: "acceptor", label: "a4", at: [3, 1], hidden: true },
  ],
  groups: [
    { id: "C1", title: "C1, round 1", members: ["a1", "a2", "a3"] },
    { id: "C2", title: "C2, round 2", members: ["a2", "a3", "a4"], hidden: true },
  ],
  steps: [
    { say: "Our example: the leader uses three acceptors, and `f = 1`. Two votes are a Phase 2 quorum.",
      do: [
        { op: "set", id: "p", lines: ["round 1"] },
        { op: "set", id: "m", lines: ["1: C1"] },
      ] },
    { say: "The acceptor `a1` fails. The protocol does nothing about it.",
      do: [{ op: "mark", id: "a1", state: "down" }] },
    { say: "The next write still gets two votes, so it is chosen. No reconfiguration is necessary for it.",
      do: [
        { op: "msg", from: "p", to: ["a2", "a3"], label: "Phase2A(1, x)" },
        { op: "set", id: "a2", lines: ["x"] },
        { op: "set", id: "a3", lines: ["x"] },
      ] },
    { do: [
      { op: "msg", from: "a2", to: "p", label: "Phase2B(1)" },
      { op: "msg", from: "a3", to: "p", label: "Phase2B(1)" },
      { op: "set", id: "p", lines: ["round 1", "x chosen"] },
    ] },
    { say: "But a second failure would stop the writes. An administrator, or a service, tells the leader which acceptors to use.",
      do: [
        { op: "msg", from: "op", to: "p", label: "use a2, a3, a4" },
        { op: "show", id: "a4" },
        { op: "mark", id: "a4", state: "new" },
      ] },
    { say: "Only now does the protocol start its part: the leader takes round 2 with this configuration.",
      do: [
        { op: "msg", from: "p", to: "m", label: "MatchA(2, C2)" },
        { op: "set", id: "m", lines: ["1: C1", "2: C2"] },
      ] },
    { say: "`C2` is active. But the matchmakers keep `C1`, and it stays necessary until the garbage collection.", do: [
      { op: "msg", from: "m", to: "p", label: "MatchB(2, {(1, C1)})" },
      { op: "hide", id: "C1" },
      { op: "show", id: "C2" },
      { op: "set", id: "p", lines: ["round 2"] },
    ] },
  ],
};
export default scene;
