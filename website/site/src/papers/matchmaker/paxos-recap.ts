// Figure 1 of the paper (f = 1), then a second round, which the figure does
// not show.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "Two rounds with one fixed set of acceptors",
  grid: [3, 2],
  actors: [
    { id: "c", kind: "client", label: "c1", at: [0, 0] },
    { id: "p1", kind: "proposer", label: "p1", at: [1, 0] },
    { id: "p2", kind: "proposer", label: "p2", at: [2, 0] },
    { id: "a1", kind: "acceptor", label: "a1", at: [0, 1] },
    { id: "a2", kind: "acceptor", label: "a2", at: [1, 1] },
    { id: "a3", kind: "acceptor", label: "a3", at: [2, 1] },
  ],
  steps: [
    { say: "Figure 1 of the paper: the client `c1` sends the value `x` to the proposer `p1`, which owns round 0.",
      do: [
        { op: "set", id: "a1", lines: ["no vote"] },
        { op: "set", id: "a2", lines: ["no vote"] },
        { op: "set", id: "a3", lines: ["no vote"] },
        { op: "msg", from: "c", to: "p1", label: "x" },
        { op: "set", id: "p1", lines: ["round 0"] },
      ] },
    { say: "Phase 1 of round 0: `p1` asks a quorum.",
      do: [
        { op: "msg", from: "p1", to: ["a1", "a2"], label: "Phase1A(0)" },
        { op: "set", id: "a1", lines: ["r = 0", "no vote"] },
        { op: "set", id: "a2", lines: ["r = 0", "no vote"] },
      ] },
    { say: "Each acceptor reports its last vote as `vr` and `vv`. There is none.",
      do: [
        { op: "msg", from: "a1", to: "p1", label: "Phase1B(0, -1, null)" },
        { op: "msg", from: "a2", to: "p1", label: "Phase1B(0, -1, null)" },
      ] },
    { say: "Phase 2: nobody voted, so `p1` can propose the value of the client.",
      do: [
        { op: "msg", from: "p1", to: ["a1", "a2"], label: "Phase2A(0, x)" },
        { op: "set", id: "a1", lines: ["r = 0", "x in 0"] },
        { op: "set", id: "a2", lines: ["r = 0", "x in 0"] },
        { op: "mark", id: "a1", state: "voted" },
        { op: "mark", id: "a2", state: "voted" },
      ] },
    { say: "Two of three acceptors voted, so `x` is chosen.",
      do: [
        { op: "msg", from: "a1", to: "p1", label: "Phase2B(0)" },
        { op: "msg", from: "a2", to: "p1", label: "Phase2B(0)" },
        { op: "mark", id: "p1", state: "chosen" },
      ] },
    { say: "The proposer tells the client.",
      do: [
        { op: "msg", from: "p1", to: "c", label: "x is chosen" },
        { op: "mark", id: "c", state: "chosen" },
      ] },
    { say: "Figure 1 of the paper stops here; the rest is our example. Later `p2` runs round 1 with another quorum.",
      do: [
        { op: "set", id: "p2", lines: ["round 1"] },
        { op: "msg", from: "p2", to: ["a2", "a3"], label: "Phase1A(1)" },
        { op: "set", id: "a2", lines: ["r = 1", "x in 0"] },
        { op: "set", id: "a3", lines: ["r = 1", "no vote"] },
      ] },
    { say: "The acceptor `a3` has no vote.",
      do: [
        { op: "msg", from: "a3", to: "p2", label: "Phase1B(1, -1, null)" },
      ] },
    { say: "But `a2` is in both quorums, and it reports `x`.",
      do: [
        { op: "msg", from: "a2", to: "p2", label: "Phase1B(1, 0, x)" },
        { op: "lit", set: "v", ids: ["a1", "a2"], title: "Phase 2 quorum of round 0" },
        { op: "lit", set: "q", ids: ["a2", "a3"], title: "Phase 1 quorum of round 1" },
        { op: "set", id: "p2", lines: ["round 1", "must use x"] },
      ] },
    { say: "So `p2` proposes `x` again, and no other value.",
      do: [
        { op: "msg", from: "p2", to: ["a2", "a3"], label: "Phase2A(1, x)" },
        { op: "lit", set: "v", ids: null },
        { op: "lit", set: "q", ids: null },
        { op: "set", id: "a2", lines: ["r = 1", "x in 1"] },
        { op: "set", id: "a3", lines: ["r = 1", "x in 1"] },
        { op: "mark", id: "a3", state: "voted" },
      ] },
    { do: [
        { op: "msg", from: "a2", to: "p2", label: "Phase2B(1)" },
        { op: "msg", from: "a3", to: "p2", label: "Phase2B(1)" },
        { op: "mark", id: "p2", state: "chosen" },
      ] },
  ],
};
export default scene;
