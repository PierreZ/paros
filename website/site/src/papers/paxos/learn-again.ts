// Paxos Made Simple, section 2.3: the news of a chosen value is lost, and a new
// proposal finds it.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "Learn by a new proposal",
  grid: [3, 3],
  actors: [
    { id: "p1", kind: "proposer", label: "p1", at: [0, 0] },
    { id: "p2", kind: "proposer", label: "p2", at: [2, 0] },
    { id: "a1", kind: "acceptor", label: "a1", at: [0, 1] },
    { id: "a2", kind: "acceptor", label: "a2", at: [1, 1] },
    { id: "a3", kind: "acceptor", label: "a3", at: [2, 1] },
    { id: "l1", kind: "learner", label: "l1", at: [1, 2] }, 
  ],
  steps: [
    { say: "`p1` finished phase 1 with `a1` and `a2`. They reported no proposal.",
      do: [
        { op: "set", id: "p1", lines: ["(1, X)"] },
        { op: "set", id: "a1", lines: ["promised 1"] },
        { op: "set", id: "a2", lines: ["promised 1"] },
      ] },
    { say: "`a1` and `a2` accept `(1, X)`. `X` is chosen.",
      do: [
        { op: "msg", from: "p1", to: ["a1", "a2"], label: "accept (1, X)" },
        { op: "set", id: "a1", lines: ["promised 1", "accepted (1,\u00a0X)"] },
        { op: "set", id: "a2", lines: ["promised 1", "accepted (1,\u00a0X)"] },
        { op: "mark", id: "a1", state: "chosen" },
        { op: "mark", id: "a2", state: "chosen" },
      ] },
    { say: "They tell the learner, `l1`, but both messages are lost.",
      do: [
        { op: "msg", from: "a1", to: "l1", label: "accepted (1, X)", lost: true },
        { op: "msg", from: "a2", to: "l1", label: "accepted (1, X)", lost: true },
        { op: "set", id: "l1", lines: ["knows nothing"] },
      ] },
    { say: "`a1` stops.",
      do: [{ op: "mark", id: "a1", state: "down" }] },
    { say: "`l1` asks the acceptors that still work.",
      do: [{ op: "msg", from: "l1", to: ["a2", "a3"], label: "accepted?" }] },
    { say: "`a2` accepted `(1, X)`, and `a3` accepted nothing.",
      do: [
        { op: "msg", from: "a2", to: "l1", label: "(1, X)" },
        { op: "msg", from: "a3", to: "l1", label: "none" },
        { op: "set", id: "l1", lines: ["(1, X): 1 of 3", "a1: ?"] },
      ] },
    { say: "One of three is not a majority, and `a1` is silent. `l1` cannot know if `X` is chosen." },
    { say: "`l1` asks `p2` to issue a proposal.",
      do: [
        { op: "msg", from: "l1", to: "p2", label: "please propose" },
        { op: "set", id: "p2", lines: ["number 2"] },
      ] },
    { say: "`p2` runs phase 1 with number 2. `a2` and `a3` promise.",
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
    { say: "Phase 2 with `(2, X)`. `a2` and `a3` accept, so `(2, X)` is chosen.",
      do: [
        { op: "msg", from: "p2", to: ["a2", "a3"], label: "accept (2, X)" },
        { op: "set", id: "a2", lines: ["promised 2", "accepted (2,\u00a0X)"] },
        { op: "set", id: "a3", lines: ["promised 2", "accepted (2,\u00a0X)"] },
        { op: "mark", id: "a3", state: "chosen" },
      ] },
    { say: "They tell `l1`. It sees a majority for `(2, X)` and learns `X`.",
      do: [
        { op: "msg", from: "a2", to: "l1", label: "accepted (2, X)" },
        { op: "msg", from: "a3", to: "l1", label: "accepted (2, X)" },
        { op: "set", id: "l1", lines: ["learned X"] },
      ] },
  ],
};
export default scene;
