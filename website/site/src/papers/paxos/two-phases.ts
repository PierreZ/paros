// Paxos Made Simple, section 2.2: the two phases, with one proposer, no
// failure and no lost message.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "One clean run",
  marks: { voted: "accepted", quorum: "majority" },
  grid: [3, 2],
  actors: [
    { id: "p1", kind: "proposer", label: "p1", at: [1, 0] },
    { id: "a1", kind: "acceptor", label: "a1", at: [0, 1] },
    { id: "a2", kind: "acceptor", label: "a2", at: [1, 1] },
    { id: "a3", kind: "acceptor", label: "a3", at: [2, 1] },
  ],
  steps: [
    { say: "`p1` wants `X`. It selects number 1.",
      do: [{ op: "set", id: "p1", lines: ["number 1", "wants X"] }] },
    { say: "Phase 1a. It sends a prepare request to `a1` and `a2`, which are a majority.",
      do: [{ op: "msg", from: "p1", to: ["a1", "a2"], label: "prepare 1" }] },
    { say: "Phase 1b. Each of the two promises to accept nothing below 1.",
      do: [
        { op: "set", id: "a1", lines: ["promised 1"] },
        { op: "set", id: "a2", lines: ["promised 1"] },
      ] },
    { say: "Each one answers with its promise, and reports that it accepted no proposal.",
      do: [
        { op: "msg", from: "a1", to: "p1", label: "promise 1, none" },
        { op: "msg", from: "a2", to: "p1", label: "promise 1, none" },
      ] },
    { say: "A majority answered and reported no proposal. `p1` can use its own value.",
      do: [
        { op: "mark", id: "a1", state: "quorum" },
        { op: "mark", id: "a2", state: "quorum" },
        { op: "set", id: "p1", lines: ["(1, X)"] },
      ] },
    { say: "Phase 2a. It sends an accept request for `(1, X)` to the same acceptors.",
      do: [
        { op: "msg", from: "p1", to: ["a1", "a2"], label: "accept (1, X)" },
        { op: "mark", id: "a1", state: "idle" },
        { op: "mark", id: "a2", state: "idle" },
      ] },
    { say: "Phase 2b. No acceptor promised a number above 1, so each one accepts.",
      do: [
        { op: "set", id: "a1", lines: ["promised 1", "accepted (1,\u00a0X)"] },
        { op: "set", id: "a2", lines: ["promised 1", "accepted (1,\u00a0X)"] },
        { op: "mark", id: "a1", state: "voted" },
        { op: "mark", id: "a2", state: "voted" },
      ] },
    { say: "A majority accepted `(1, X)`. `X` is chosen, and `a3` has heard nothing.",
      do: [
        { op: "mark", id: "a1", state: "chosen" },
        { op: "mark", id: "a2", state: "chosen" },
      ] },
  ],
};
export default scene;
