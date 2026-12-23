// Paxos Made Simple, section 2.2: a proposer abandons a proposal, and one of
// its accept requests arrives late.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "An abandoned proposal arrives late",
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
    { say: "`p1` prepares number 1. `a1` and `a2` promise.",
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
    { say: "`p2` prepares number 2. `a2` and `a3` promise.",
      do: [
        { op: "msg", from: "p2", to: ["a2", "a3"], label: "prepare 2" },
        { op: "set", id: "a2", lines: ["promised 2"] },
        { op: "set", id: "a3", lines: ["promised 2"] },
      ] },
    { say: "They report no proposal, so `p2` can propose `Y`.",
      do: [
        { op: "msg", from: "a2", to: "p2", label: "promise 2, none" },
        { op: "msg", from: "a3", to: "p2", label: "promise 2, none" },
        { op: "set", id: "p2", lines: ["(2, Y)"] },
      ] },
    { say: "`p1` sends its accept requests. The one to `a1` is slow, and `a2` refuses because it promised 2.",
      do: [
        { op: "msg", from: "p1", to: "a2", label: "accept (1, X)" },
        { op: "set", id: "a2", lines: ["promised 2", "refuses (1, X)"] },
      ] },
    { say: "`a2` tells why. `p1` abandons number 1, and will never use this number again.",
      do: [
        { op: "msg", from: "a2", to: "p1", label: "I promised 2" },
        { op: "set", id: "p1", lines: ["abandoned 1"] },
      ] },
    { say: "`a2` and `a3` accept `(2, Y)`. `Y` is chosen.",
      do: [
        { op: "msg", from: "p2", to: ["a2", "a3"], label: "accept (2, Y)" },
        { op: "set", id: "a2", lines: ["promised 2", "accepted (2,\u00a0Y)"] },
        { op: "set", id: "a3", lines: ["promised 2", "accepted (2,\u00a0Y)"] },
        { op: "mark", id: "a2", state: "chosen" },
        { op: "mark", id: "a3", state: "chosen" },
      ] },
    { say: "The slow accept request arrives now. `a1` promised only 1, so it accepts `(1, X)`.",
      do: [
        { op: "msg", from: "p1", to: "a1", label: "accept (1, X)" },
        { op: "set", id: "a1", lines: ["promised 1", "accepted (1,\u00a0X)"] },
        { op: "mark", id: "a1", state: "voted" },
      ] },
    { say: "This does no harm. `a2` and `a3` refuse number 1, so `(1, X)` stays at one acceptor of three.",
      do: [{ op: "set", id: "a1", lines: ["promised 1", "accepted (1,\u00a0X)", "1 of 3"] }] },
    { say: "`p1` tries again with number 3. `a1` and `a2` promise.",
      do: [
        { op: "msg", from: "p1", to: ["a1", "a2"], label: "prepare 3" },
        { op: "set", id: "p1", lines: ["number 3"] },
        { op: "set", id: "a1", lines: ["promised 3", "accepted (1,\u00a0X)"] },
        { op: "set", id: "a2", lines: ["promised 3", "accepted (2,\u00a0Y)"] },
      ] },
    { say: "The answers report two proposals: `(1, X)` and `(2, Y)`.",
      do: [
        { op: "msg", from: "a1", to: "p1", label: "promise 3, (1, X)" },
        { op: "msg", from: "a2", to: "p1", label: "promise 3, (2, Y)" },
      ] },
    { say: "Number 2 is the highest, so `p1` must use `Y`. It drops its own `X`.",
      do: [{ op: "set", id: "p1", lines: ["(3, Y)", "not X"] }] },
    { say: "`a1` and `a2` accept `(3, Y)`. The chosen value is still `Y`.",
      do: [
        { op: "msg", from: "p1", to: ["a1", "a2"], label: "accept (3, Y)" },
        { op: "set", id: "a1", lines: ["promised 3", "accepted (3,\u00a0Y)"] },
        { op: "set", id: "a2", lines: ["promised 3", "accepted (3,\u00a0Y)"] },
        { op: "mark", id: "a1", state: "chosen" },
      ] },
  ],
};
export default scene;
