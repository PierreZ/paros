// Paxos Made Simple, section 2.2: the same run with an acceptor that remembers
// its promise and its proposal after a restart.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "After: an acceptor that remembers",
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
    { say: "The same start. `p1` prepares number 1, and `a1` and `a2` promise.",
      do: [
        { op: "msg", from: "p1", to: ["a1", "a2"], label: "prepare 1" },
        { op: "set", id: "a1", lines: ["promised 1"] },
        { op: "set", id: "a2", lines: ["promised 1"] },
      ] },
    { say: "Both report no proposal, so `p1` can propose its own value `X`.",
      do: [
        { op: "msg", from: "a1", to: "p1", label: "promise 1, none" },
        { op: "msg", from: "a2", to: "p1", label: "promise 1, none" },
        { op: "set", id: "p1", lines: ["(1, X)"] },
      ] },
    { say: "`a1` and `a2` accept `(1, X)`, and `X` is chosen.",
      do: [
        { op: "msg", from: "p1", to: ["a1", "a2"], label: "accept (1, X)" },
        { op: "set", id: "a1", lines: ["promised 1", "accepted (1,\u00a0X)"] },
        { op: "set", id: "a2", lines: ["promised 1", "accepted (1,\u00a0X)"] },
        { op: "mark", id: "a1", state: "chosen" },
        { op: "mark", id: "a2", state: "chosen" },
      ] },
    { say: "`a2` stops.",
      do: [{ op: "mark", id: "a2", state: "down" }] },
    { say: "`a2` restarts. It still knows its promise and its proposal.",
      do: [{ op: "mark", id: "a2", state: "chosen" }] },
    { say: "A second copy of `prepare 1` arrives. `a2` already accepted proposal 1, so it ignores the request.",
      do: [{ op: "msg", from: "p1", to: "a2", label: "prepare 1" }] },
    { say: "`p2` prepares number 2. `a2` and `a3` promise.",
      do: [
        { op: "msg", from: "p2", to: ["a2", "a3"], label: "prepare 2" },
        { op: "set", id: "a2", lines: ["promised 2", "accepted (1,\u00a0X)"] },
        { op: "set", id: "a3", lines: ["promised 2"] },
      ] },
    { say: "`a2` reports `(1, X)`, and `a3` reports nothing. `p2` must use `X`.",
      do: [
        { op: "msg", from: "a2", to: "p2", label: "promise 2, (1, X)" },
        { op: "msg", from: "a3", to: "p2", label: "promise 2, none" },
        { op: "set", id: "p2", lines: ["(2, X)"] },
      ] },
    { say: "`a2` and `a3` accept `(2, X)`.",
      do: [
        { op: "msg", from: "p2", to: ["a2", "a3"], label: "accept (2, X)" },
        { op: "set", id: "a2", lines: ["promised 2", "accepted (2,\u00a0X)"] },
        { op: "set", id: "a3", lines: ["promised 2", "accepted (2,\u00a0X)"] },
        { op: "mark", id: "a3", state: "voted" },
      ] },
    { say: "Proposal 2 is chosen, and the value is still `X`.",
      do: [{ op: "mark", id: "a3", state: "chosen" }] },
  ],
};
export default scene;
