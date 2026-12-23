// The design of the paper in one drawing. One box stands for each set of
// machines.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "A leader moves its log from C0 to C1",
  grid: [3, 3],
  actors: [
    { id: "m", kind: "matchmaker", label: "matchmakers", at: [1, 0] },
    { id: "c", kind: "client", label: "client", at: [0, 1] },
    { id: "p", kind: "leader", label: "leader", at: [1, 1] },
    { id: "a", kind: "acceptor", label: "C0", at: [0, 2] },
    { id: "b", kind: "acceptor", label: "C1", at: [2, 2], hidden: true },
  ],
  steps: [
    { say: "Our example; one box is a full set of machines. Round 0 uses the configuration `C0`, and the matchmakers have it in their log.",
      do: [
        { op: "set", id: "m", lines: ["0: C0"] },
        { op: "set", id: "p", lines: ["round 0"] },
      ] },
    { say: "A write goes from the client to the leader, then to `C0`. The matchmakers do nothing.",
      do: [
        { op: "msg", from: "c", to: "p", label: "x" },
      ] },
    { do: [
        { op: "msg", from: "p", to: "a", label: "Phase2A, slot 1: x" },
        { op: "set", id: "a", lines: ["x"] },
      ] },
    { do: [
        { op: "msg", from: "a", to: "p", label: "Phase2B, slot 1" },
      ] },
    { say: "The leader wants other acceptors. It does not edit `C0`: it starts round 1 with `C1`.",
      do: [
        { op: "show", id: "b" },
        { op: "mark", id: "b", state: "new" },
        { op: "set", id: "p", lines: ["round 1"] },
      ] },
    { say: "It sends `C1` to the matchmakers. The same round trip asks for the older configurations.",
      do: [
        { op: "msg", from: "p", to: "m", label: "MatchA(1, C1)" },
        { op: "set", id: "m", lines: ["0: C0", "1: C1"] },
      ] },
    { say: "The answer: round 0 used `C0`.",
      do: [
        { op: "msg", from: "m", to: "p", label: "MatchB(1, {(0, C0)})" },
      ] },
    { say: "Phase 1 closes round 0 at `C0` and finds its values. With an optimization of the paper, new writes do not wait for this step.",
      do: [
        { op: "msg", from: "p", to: "a", label: "Phase1A(1)" },
      ] },
    { do: [
        { op: "msg", from: "a", to: "p", label: "Phase1B: x in slot 1" },
      ] },
    { say: "The next write goes only to `C1`.",
      do: [
        { op: "msg", from: "c", to: "p", label: "y" },
      ] },
    { do: [
        { op: "msg", from: "p", to: "b", label: "Phase2A, slot 2: y" },
        { op: "set", id: "b", lines: ["y"] },
      ] },
    { do: [
        { op: "msg", from: "b", to: "p", label: "Phase2B, slot 2" },
      ] },
    { say: "When it is safe, the leader tells the matchmakers to forget `C0`. Then the machines of `C0` can stop.",
      do: [
        { op: "msg", from: "p", to: "m", label: "GarbageA(1)" },
        { op: "set", id: "m", lines: ["1: C1"] },
      ] },
    { do: [
        { op: "msg", from: "m", to: "p", label: "GarbageB(1)" },
        { op: "mark", id: "a", state: "retired" },
      ] },
  ],
};
export default scene;
