// Section 2.2 of the paper: the rule P1a in four cases (no promise, a higher
// promise, an equal promise, and no promise after an older proposal).
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "Four cases, one rule",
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
    { say: "The proposer `p1` sends prepare requests with number 1 to `a1` and `a2`. They promise 1.",
      do: [
        { op: "msg", from: "p1", to: ["a1", "a2"], label: "prepare 1" },
        { op: "set", id: "a1", lines: ["promised 1"] },
        { op: "set", id: "a2", lines: ["promised 1"] },
      ] },
    { say: "They answer that they accepted nothing. `p1` can use any value, and it takes `X`.",
      do: [
        { op: "msg", from: "a1", to: "p1", label: "promise 1, none" },
        { op: "msg", from: "a2", to: "p1", label: "promise 1, none" },
        { op: "set", id: "p1", lines: ["(1, X)"] },
      ] },
    { say: "`a3` has made no promise. It accepts the first proposal that it receives, as the rule P1 says.",
      do: [
        { op: "msg", from: "p1", to: "a3", label: "accept (1, X)" },
        { op: "set", id: "a3", lines: ["accepted", "(1, X)"] },
        { op: "mark", id: "a3", state: "voted" },
      ] },
    { say: "`p2` sends prepare requests with number 2. `a1` and `a2` can always answer, and they promise 2.",
      do: [
        { op: "msg", from: "p2", to: ["a1", "a2"], label: "prepare 2" },
        { op: "set", id: "a1", lines: ["promised 2"] },
        { op: "set", id: "a2", lines: ["promised 2"] },
      ] },
    { say: "They accepted nothing, so `p2` can use any value. It takes `Y`.",
      do: [
        { op: "msg", from: "a1", to: "p2", label: "promise 2, none" },
        { op: "msg", from: "a2", to: "p2", label: "promise 2, none" },
        { op: "set", id: "p2", lines: ["(2, Y)"] },
      ] },
    { say: "The other accept requests for `(1, X)` arrive only now.",
      do: [
        { op: "msg", from: "p1", to: ["a1", "a2"], label: "accept (1, X)" },
      ] },
    { say: "`a1` and `a2` promised 2, and 1 is below 2. They do not accept.",
      do: [
        { op: "set", id: "a1", lines: ["promised 2", "refuses (1, X)"] },
        { op: "set", id: "a2", lines: ["promised 2", "refuses (1, X)"] },
      ] },
    { say: "The accept requests for `(2, Y)` arrive. The promise for 2 does not block 2, so they accept.",
      do: [
        { op: "msg", from: "p2", to: ["a1", "a2"], label: "accept (2, Y)" },
        { op: "set", id: "a1", lines: ["promised 2", "accepted", "(2, Y)"] },
        { op: "set", id: "a2", lines: ["promised 2", "accepted", "(2, Y)"] },
        { op: "mark", id: "a1", state: "voted" },
        { op: "mark", id: "a2", state: "voted" },
      ] },
    { say: "Two of three acceptors accepted `(2, Y)`. `Y` is chosen.",
      do: [
        { op: "mark", id: "a1", state: "chosen" },
        { op: "mark", id: "a2", state: "chosen" },
      ] },
    { say: "`a3` never answered a prepare request. It accepts `(2, Y)` after `(1, X)`.",
      do: [
        { op: "msg", from: "p2", to: "a3", label: "accept (2, Y)" },
        { op: "set", id: "a3", lines: ["accepted", "(2, Y)"] },
        { op: "mark", id: "a3", state: "chosen" },
      ] },
  ],
};
export default scene;
