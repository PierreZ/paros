// Our reading of sections 6 (Fast Paxos) and 8 (Cheap Paxos): with f+1
// acceptors, Phase 2 needs all of them and Phase 1 needs one (f = 1).
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "f+1 = 2 acceptors, and one is lost",
  grid: [3, 2],
  actors: [
    { id: "op", kind: "log", label: "admin", at: [0, 0] },
    { id: "p", kind: "leader", label: "p1", at: [1, 0] },
    { id: "m", kind: "matchmaker", label: "all three", at: [2, 0] },
    { id: "d1", kind: "acceptor", label: "d1", at: [0, 1] },
    { id: "d2", kind: "acceptor", label: "d2", at: [1, 1] },
    { id: "d3", kind: "acceptor", label: "d3", at: [2, 1], hidden: true },
  ],
  groups: [
    { id: "C1", title: "C1", members: ["d1", "d2"] },
    { id: "C2", title: "C2", members: ["d2", "d3"], hidden: true },
  ],
  steps: [
    { say: "Our example: now the leader uses only two acceptors. Phase 2 needs both votes, and Phase 1 needs one answer.",
      do: [
        { op: "set", id: "p", lines: ["round 1"] },
        { op: "set", id: "m", lines: ["1: C1"] },
      ] },
    { say: "The acceptor `d1` fails. The next write gets one vote of two, so it waits.",
      do: [
        { op: "mark", id: "d1", state: "down" },
        { op: "msg", from: "p", to: "d2", label: "Phase2A(1, y)" },
        { op: "set", id: "d2", lines: ["y in 1"] },
      ] },
    { do: [
      { op: "msg", from: "d2", to: "p", label: "Phase2B(1)" },
      { op: "set", id: "p", lines: ["round 1", "y waits"] },
    ] },
    { say: "Here the change is urgent, but the order still comes from outside.",
      do: [
        { op: "msg", from: "op", to: "p", label: "use d2, d3" },
        { op: "show", id: "d3" },
        { op: "mark", id: "d3", state: "new" },
      ] },
    { say: "The leader does the matchmaking of round 2.",
      do: [
        { op: "msg", from: "p", to: "m", label: "MatchA(2, C2)" },
        { op: "set", id: "m", lines: ["1: C1", "2: C2"] },
      ] },
    { do: [
      { op: "msg", from: "m", to: "p", label: "MatchB(2, {(1, C1)})" },
      { op: "set", id: "p", lines: ["round 2", "y waits"] },
    ] },
    { say: "Phase 1 on the old configuration needs only one acceptor. The survivor `d2` is sufficient.",
      do: [{ op: "msg", from: "p", to: "d2", label: "Phase1A(2)" }] },
    { do: [
      { op: "msg", from: "d2", to: "p", label: "Phase1B(2, 1, y)" },
      { op: "hide", id: "C1" },
      { op: "show", id: "C2" },
    ] },
    { say: "The write is complete with the new pair, `d2` and `d3`.",
      do: [
        { op: "msg", from: "p", to: ["d2", "d3"], label: "Phase2A(2, y)" },
        { op: "set", id: "d2", lines: ["y in 2"] },
        { op: "set", id: "d3", lines: ["y in 2"] },
      ] },
    { do: [
      { op: "msg", from: "d2", to: "p", label: "Phase2B(2)" },
      { op: "msg", from: "d3", to: "p", label: "Phase2B(2)" },
      { op: "mark", id: "C2", state: "quorum" },
      { op: "set", id: "p", lines: ["round 2", "y chosen"] },
    ] },
  ],
};
export default scene;
