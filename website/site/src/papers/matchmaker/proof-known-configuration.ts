// Case 1 of section 3.3, when H5 contains C3. The numbers are our example.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "A slow proposer in round 3",
  grid: [3, 3],
  actors: [
    { id: "p3", kind: "proposer", label: "p3", at: [1, 0] },
    { id: "a1", kind: "acceptor", label: "a1", at: [0, 1] },
    { id: "a2", kind: "acceptor", label: "a2", at: [1, 1] },
    { id: "a3", kind: "acceptor", label: "a3", at: [2, 1] },
    { id: "p5", kind: "proposer", label: "p5", at: [1, 2] },
  ],
  groups: [
    { id: "C3", title: "round 3: C3", members: ["a1", "a2", "a3"] },
  ],
  steps: [
    { say: "Our example: round 3 uses `C3`. Its proposer `p3` can start Phase 2, but it is slow, and no acceptor has a vote.",
      do: [
        { op: "set", id: "p3", lines: ["round 3", "value y"] },
        { op: "set", id: "a1", lines: ["no vote"] },
        { op: "set", id: "a2", lines: ["no vote"] },
        { op: "set", id: "a3", lines: ["no vote"] },
      ] },
    { say: "The matchmakers reported only `C3` to the proposer `p5`. It sends Phase 1 of round 5 to all of `C3`, and one message is lost.",
      do: [
        { op: "set", id: "p5", lines: ["round 5"] },
        { op: "msg", from: "p5", to: ["a2", "a3"], label: "Phase1A(5)" },
        { op: "msg", from: "p5", to: "a1", label: "Phase1A(5)", lost: true },
        { op: "set", id: "a2", lines: ["r = 5", "no vote"] },
        { op: "set", id: "a3", lines: ["r = 5", "no vote"] },
      ] },
    { say: "The Phase 1 quorum `Q = {a2, a3}` answers. It has no vote in round 3, and it ignores every round below 5 from now on.",
      do: [
        { op: "msg", from: "a2", to: "p5", label: "Phase1B(5, -1, null)" },
        { op: "msg", from: "a3", to: "p5", label: "Phase1B(5, -1, null)" },
        { op: "lit", set: "q", ids: ["a2", "a3"], title: "Q, a Phase 1 quorum of C3" },
        { op: "set", id: "p5", lines: ["round 5", "k = -1"] },
      ] },
    { say: "Now the slow `p3` sends its value `y`.",
      do: [
        { op: "msg", from: "p3", to: ["a1", "a2", "a3"], label: "Phase2A(3, y)" },
        { op: "set", id: "a1", lines: ["r = 3", "y in 3"] },
        { op: "mark", id: "a1", state: "voted" },
      ] },
    { say: "Only `a1` votes. The acceptors of `Q` ignore the message.",
      do: [
        { op: "msg", from: "a1", to: "p3", label: "Phase2B(3)" },
        { op: "set", id: "p3", lines: ["round 3", "1 vote of 2"] },
      ] },
    { say: "Each Phase 2 quorum of `C3` needs `a2` or `a3`. So round 3 never chooses `y`.",
      do: [{ op: "lit", set: "v", ids: ["a1", "a2"], title: "a Phase 2 quorum of C3" }] },
  ],
};
export default scene;
