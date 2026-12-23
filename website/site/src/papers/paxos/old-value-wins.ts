// Paxos Made Simple, section 2.2: a proposer that hears of an accepted
// proposal proposes that value (P2c).
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "Proposer 2 wants Y and proposes X",
  marks: { voted: "accepted" },
  grid: [3, 2],
  actors: [
    { id: "p1", kind: "proposer", label: "p1", at: [0, 0] },
    { id: "p2", kind: "proposer", label: "p2", at: [2, 0] },
    { id: "a1", kind: "acceptor", label: "a1", at: [0, 1] },
    { id: "a2", kind: "acceptor", label: "a2", at: [1, 1] },
    { id: "a3", kind: "acceptor", label: "a3", at: [2, 1] },
  ],
  steps: [
    { say: "`p1` wants `X`, and it selects number 1.",
      do: [{ op: "set", id: "p1", lines: ["number 1", "wants X"] }] },
    { say: "It sends `prepare 1`. `a1` and `a2` promise.",
      do: [
        { op: "msg", from: "p1", to: ["a1", "a2"], label: "prepare 1" },
        { op: "set", id: "a1", lines: ["promised 1"] },
        { op: "set", id: "a2", lines: ["promised 1"] },
      ] },
    { say: "They report no proposal, so `p1` can propose `X`.",
      do: [
        { op: "msg", from: "a1", to: "p1", label: "promise 1, none" },
        { op: "msg", from: "a2", to: "p1", label: "promise 1, none" },
        { op: "set", id: "p1", lines: ["(1, X)"] },
      ] },
    { say: "`p1` runs phase 2. `a1` and `a2` accept `(1, X)`.",
      do: [
        { op: "msg", from: "p1", to: ["a1", "a2"], label: "accept (1, X)" },
        { op: "set", id: "a1", lines: ["promised 1", "accepted (1,\u00a0X)"] },
        { op: "set", id: "a2", lines: ["promised 1", "accepted (1,\u00a0X)"] },
        { op: "mark", id: "a1", state: "voted" },
        { op: "mark", id: "a2", state: "voted" },
      ] },
    { say: "`X` is chosen.",
      do: [
        { op: "mark", id: "a1", state: "chosen" },
        { op: "mark", id: "a2", state: "chosen" },
      ] },
    { say: "`p2` wants `Y` and knows nothing of `X`. It selects number 2.",
      do: [{ op: "set", id: "p2", lines: ["number 2", "wants Y"] }] },
    { say: "It sends `prepare 2` to `a2` and `a3`. Both promise.",
      do: [
        { op: "msg", from: "p2", to: ["a2", "a3"], label: "prepare 2" },
        { op: "set", id: "a2", lines: ["promised 2", "accepted (1,\u00a0X)"] },
        { op: "set", id: "a3", lines: ["promised 2"] },
      ] },
    { say: "`a2` reports `(1, X)`, and `a3` reports nothing.",
      do: [
        { op: "msg", from: "a2", to: "p2", label: "promise 2, (1, X)" },
        { op: "msg", from: "a3", to: "p2", label: "promise 2, none" },
      ] },
    { say: "`a2` is in both majorities. Because of its report, `p2` must use `X`.",
      do: [{ op: "set", id: "p2", lines: ["(2, X)", "not Y"] }] },
    { say: "`p2` sends accept requests for `(2, X)`. `a2` and `a3` accept.",
      do: [
        { op: "msg", from: "p2", to: ["a2", "a3"], label: "accept (2, X)" },
        { op: "set", id: "a2", lines: ["promised 2", "accepted (2,\u00a0X)"] },
        { op: "set", id: "a3", lines: ["promised 2", "accepted (2,\u00a0X)"] },
        { op: "mark", id: "a3", state: "voted" },
      ] },
    { say: "Proposal `(2, X)` is chosen too. The chosen value did not change.",
      do: [{ op: "mark", id: "a3", state: "chosen" }] },
  ],
};
export default scene;
