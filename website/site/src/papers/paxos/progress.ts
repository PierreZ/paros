// Paxos Made Simple, section 2.4: two proposers that block each other, then one
// distinguished proposer.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "The duel, then one distinguished proposer",
  grid: [3, 2],
  actors: [
    { id: "p1", kind: "proposer", label: "p1", at: [0, 0] },
    { id: "p2", kind: "proposer", label: "p2", at: [2, 0] },
    { id: "a1", kind: "acceptor", label: "a1", at: [0, 1] },
    { id: "a2", kind: "acceptor", label: "a2", at: [1, 1] },
    { id: "a3", kind: "acceptor", label: "a3", at: [2, 1] },
  ],
  steps: [
    { say: "`p1` finished phase 1 with number 1. Then `p2` finished phase 1 with number 2, and each acceptor promised 2 and reported nothing.",
      do: [
        { op: "set", id: "p1", lines: ["number 1", "wants X"] },
        { op: "set", id: "p2", lines: ["number 2", "wants Y"] },
        { op: "set", id: "a1", lines: ["promised 2"] },
        { op: "set", id: "a2", lines: ["promised 2"] },
        { op: "set", id: "a3", lines: ["promised 2"] },
      ] },
    { say: "The accept requests for `(1, X)` arrive. Each acceptor promised 2, so it refuses.",
      do: [
        { op: "msg", from: "p1", to: ["a1", "a2", "a3"], label: "accept (1, X)" },
        { op: "set", id: "a1", lines: ["promised 2", "refuses (1, X)"] },
        { op: "set", id: "a2", lines: ["promised 2", "refuses (1, X)"] },
        { op: "set", id: "a3", lines: ["promised 2", "refuses (1, X)"] },
      ] },
    { say: "`p1` starts again with number 3. Each acceptor promises 3.",
      do: [
        { op: "msg", from: "p1", to: ["a1", "a2", "a3"], label: "prepare 3" },
        { op: "set", id: "p1", lines: ["number 3", "wants X"] },
        { op: "set", id: "a1", lines: ["promised 3"] },
        { op: "set", id: "a2", lines: ["promised 3"] },
        { op: "set", id: "a3", lines: ["promised 3"] },
      ] },
    { say: "The acceptors report no proposal. `p1` finished phase 1 with number 3.",
      do: [
        { op: "msg", from: "a1", to: "p1", label: "promise 3, none" },
        { op: "msg", from: "a2", to: "p1", label: "promise 3, none" },
        { op: "msg", from: "a3", to: "p1", label: "promise 3, none" },
      ] },
    { say: "Now the accept requests for `(2, Y)` arrive too late, and they are refused.",
      do: [
        { op: "msg", from: "p2", to: ["a1", "a2", "a3"], label: "accept (2, Y)" },
        { op: "set", id: "a1", lines: ["promised 3", "refuses (2, Y)"] },
        { op: "set", id: "a2", lines: ["promised 3", "refuses (2, Y)"] },
        { op: "set", id: "a3", lines: ["promised 3", "refuses (2, Y)"] },
      ] },
    { say: "`p2` starts again with number 4. Each acceptor promises 4.",
      do: [
        { op: "msg", from: "p2", to: ["a1", "a2", "a3"], label: "prepare 4" },
        { op: "set", id: "p2", lines: ["number 4", "wants Y"] },
        { op: "set", id: "a1", lines: ["promised 4"] },
        { op: "set", id: "a2", lines: ["promised 4"] },
        { op: "set", id: "a3", lines: ["promised 4"] },
      ] },
    { say: "The acceptors report no proposal. `p2` finished phase 1 with number 4.",
      do: [
        { op: "msg", from: "a1", to: "p2", label: "promise 4, none" },
        { op: "msg", from: "a2", to: "p2", label: "promise 4, none" },
        { op: "msg", from: "a3", to: "p2", label: "promise 4, none" },
      ] },
    { say: "This can continue with no end. No acceptor accepted anything, so nothing is wrong and nothing is chosen." },
    { say: "An election makes `p1` the distinguished proposer. `p2` stops issuing proposals.",
      do: [
        { op: "set", id: "p1", lines: ["distinguished", "number 3"] },
        { op: "set", id: "p2", lines: ["does not", "propose"] },
      ] },
    { say: "`p1` sends accept requests for `(3, X)`. The acceptors promised 4, so they refuse.",
      do: [
        { op: "msg", from: "p1", to: ["a1", "a2", "a3"], label: "accept (3, X)" },
        { op: "set", id: "a1", lines: ["promised 4", "refuses (3, X)"] },
        { op: "set", id: "a2", lines: ["promised 4", "refuses (3, X)"] },
        { op: "set", id: "a3", lines: ["promised 4", "refuses (3, X)"] },
      ] },
    { say: "They tell it about number 4. `p1` abandons number 3 and selects number 5.",
      do: [
        { op: "msg", from: "a1", to: "p1", label: "I promised 4" },
        { op: "msg", from: "a2", to: "p1", label: "I promised 4" },
        { op: "msg", from: "a3", to: "p1", label: "I promised 4" },
        { op: "set", id: "p1", lines: ["distinguished", "number 5"] },
      ] },
    { say: "It starts phase 1 with number 5. Nobody interrupts now.",
      do: [
        { op: "msg", from: "p1", to: ["a1", "a2", "a3"], label: "prepare 5" },
        { op: "set", id: "a1", lines: ["promised 5"] },
        { op: "set", id: "a2", lines: ["promised 5"] },
        { op: "set", id: "a3", lines: ["promised 5"] },
      ] },
    { say: "The acceptors report no proposal, so `p1` can propose `X`.",
      do: [
        { op: "msg", from: "a1", to: "p1", label: "promise 5, none" },
        { op: "msg", from: "a2", to: "p1", label: "promise 5, none" },
        { op: "msg", from: "a3", to: "p1", label: "promise 5, none" },
        { op: "set", id: "p1", lines: ["distinguished", "(5, X)"] },
      ] },
    { say: "The acceptors accept `(5, X)`, and `X` is chosen. One proposer that works alone makes progress.",
      do: [
        { op: "msg", from: "p1", to: ["a1", "a2", "a3"], label: "accept (5, X)" },
        { op: "set", id: "a1", lines: ["promised 5", "accepted (5,\u00a0X)"] },
        { op: "set", id: "a2", lines: ["promised 5", "accepted (5,\u00a0X)"] },
        { op: "set", id: "a3", lines: ["promised 5", "accepted (5,\u00a0X)"] },
        { op: "mark", id: "a1", state: "chosen" },
        { op: "mark", id: "a2", state: "chosen" },
        { op: "mark", id: "a3", state: "chosen" },
      ] },
  ],
};
export default scene;
