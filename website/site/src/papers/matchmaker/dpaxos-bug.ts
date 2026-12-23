// Appendix D: the counterexample to the garbage collection of DPaxos (three
// zones, fd = 1, fz = 0). In the last step the text of the paper says that E
// and G accept z, but its figure and the intent of proposer 3 give E and F.
// This scene follows the figure. The rows of the proposers are between the
// zones, so that the wires stay short.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "DPaxos forgets an intent too early",
  grid: [3, 5],
  actors: [
    { id: "A", kind: "acceptor", label: "A", at: [0, 0] },
    { id: "B", kind: "acceptor", label: "B", at: [1, 0] },
    { id: "C", kind: "acceptor", label: "C", at: [2, 0] },
    { id: "p1", kind: "proposer", label: "1", at: [1, 1] },
    { id: "D", kind: "acceptor", label: "D", at: [0, 2] },
    { id: "E", kind: "acceptor", label: "E", at: [1, 2] },
    { id: "F", kind: "acceptor", label: "F", at: [2, 2] },
    { id: "p2", kind: "proposer", label: "2", at: [2, 3], hidden: true },
    { id: "gc", kind: "log", label: "collector", at: [1, 3], hidden: true },
    { id: "p3", kind: "proposer", label: "3", at: [0, 3], hidden: true },
    { id: "G", kind: "acceptor", label: "G", at: [0, 4] },
    { id: "H", kind: "acceptor", label: "H", at: [1, 4] },
    { id: "I", kind: "acceptor", label: "I", at: [2, 4] },
  ],
  groups: [
    { id: "Z1", title: "zone 1", members: ["A", "B", "C"] },
    { id: "Z2", title: "zone 2", members: ["D", "E", "F"] },
    { id: "Z3", title: "zone 3", members: ["G", "H", "I"] },
  ],
  steps: [
    { say: "The example of Appendix D: proposer 1 uses ballot 0, and asks two nodes in each of two zones. It leaves its intent there: `{B,C}`, the nodes that will vote.",
      do: [
        { op: "set", id: "p1", lines: ["ballot 0"] },
        { op: "msg", from: "p1", to: ["A", "B", "D", "E"], label: "prepare(0)" },
        { op: "set", id: "A", lines: ["0:{B,C}"] },
        { op: "set", id: "B", lines: ["0:{B,C}"] },
        { op: "set", id: "D", lines: ["0:{B,C}"] },
        { op: "set", id: "E", lines: ["0:{B,C}"] },
      ] },
    { say: "The four nodes answer: no vote and no older intent. So proposer 1 can propose its own value `x`.",
      do: [
        { op: "msg", from: "A", to: "p1", label: "no vote" },
        { op: "msg", from: "B", to: "p1", label: "no vote" },
        { op: "msg", from: "D", to: "p1", label: "no vote" },
        { op: "msg", from: "E", to: "p1", label: "no vote" },
      ] },
    { say: "`B` and `C` accept `x`. Two nodes of one zone are a replication quorum, so `x` is chosen.",
      do: [
        { op: "msg", from: "p1", to: ["B", "C"], label: "propose(0, x)" },
        { op: "set", id: "B", lines: ["x in 0", "0:{B,C}"] },
        { op: "set", id: "C", lines: ["x in 0"] },
        { op: "mark", id: "B", state: "chosen" },
        { op: "mark", id: "C", state: "chosen" },
      ] },
    { say: "Proposer 2 uses ballot 1, with the intent `{G,H}`.",
      do: [{ op: "show", id: "p2" }, { op: "set", id: "p2", lines: ["ballot 1"] }] },
    { do: [
        { op: "msg", from: "p2", to: ["E", "F", "H", "I"], label: "prepare(1)" },
        { op: "set", id: "E", lines: ["0:{B,C}", "1:{G,H}"] },
        { op: "set", id: "F", lines: ["1:{G,H}"] },
        { op: "set", id: "H", lines: ["1:{G,H}"] },
        { op: "set", id: "I", lines: ["1:{G,H}"] },
      ] },
    { say: "All four nodes answer, and `E` reports the old intent `{B,C}`. So proposer 2 must also ask `B` or `C`.",
      do: [
        { op: "msg", from: "E", to: "p2", label: "intent 0:{B,C}" },
        { op: "msg", from: "F", to: "p2", label: "no vote" },
        { op: "msg", from: "H", to: "p2", label: "no vote" },
        { op: "msg", from: "I", to: "p2", label: "no vote" },
      ] },
    { do: [
        { op: "msg", from: "p2", to: "C", label: "prepare(1)" },
        { op: "set", id: "C", lines: ["x in 0", "1:{G,H}"] },
      ] },
    { say: "`C` reports `x`. The intent did its work: proposer 2 must propose `x`.",
      do: [
        { op: "msg", from: "C", to: "p2", label: "x in 0" },
        { op: "set", id: "p2", lines: ["ballot 1", "takes x"] },
      ] },
    { say: "`G` accepts `x` in ballot 1. The message to `H` is lost.",
      do: [
        { op: "msg", from: "p2", to: "G", label: "propose(1, x)" },
        { op: "msg", from: "p2", to: "H", label: "propose(1, x)", lost: true },
        { op: "set", id: "G", lines: ["x in 1"] },
        { op: "mark", id: "G", state: "voted" },
      ] },
    { say: "The garbage collector asks only `G`. It sees one vote in ballot 1.",
      do: [{ op: "show", id: "gc" }] },
    { do: [
        { op: "msg", from: "G", to: "gc", label: "x in 1" },
        { op: "set", id: "gc", lines: ["saw ballot 1"] },
      ] },
    { say: "It tells all nodes to discard the intents below ballot 1; the drawing shows the four nodes that have one. The intent `{B,C}` is gone, and this is the error.",
      do: [
        { op: "msg", from: "gc", to: ["A", "B", "D", "E"], label: "discard below 1" },
        { op: "set", id: "A", lines: [] },
        { op: "set", id: "B", lines: ["x in 0"] },
        { op: "set", id: "D", lines: [] },
        { op: "mark", id: "gc", state: "wrong" },
        { op: "set", id: "E", lines: ["1:{G,H}"] },
      ] },
    { say: "Proposer 3 uses ballot 2, with the intent `{E,F}`. It asks two nodes in zone 2 and two in zone 3, so none in zone 1.",
      do: [{ op: "show", id: "p3" }, { op: "set", id: "p3", lines: ["ballot 2"] }] },
    { do: [
        { op: "msg", from: "p3", to: ["D", "E", "H", "I"], label: "prepare(2)" },
        { op: "set", id: "D", lines: ["2:{E,F}"] },
        { op: "set", id: "E", lines: ["1:{G,H}", "2:{E,F}"] },
        { op: "set", id: "H", lines: ["1:{G,H}", "2:{E,F}"] },
        { op: "set", id: "I", lines: ["1:{G,H}", "2:{E,F}"] },
      ] },
    { say: "No node reports a vote, and the only old intent is `{G,H}`. Proposer 3 already asked `H`, so it asks no other node.",
      do: [
        { op: "msg", from: "D", to: "p3", label: "no vote" },
        { op: "msg", from: "E", to: "p3", label: "no vote" },
        { op: "msg", from: "H", to: "p3", label: "no vote" },
        { op: "msg", from: "I", to: "p3", label: "no vote" },
        { op: "set", id: "p3", lines: ["ballot 2", "takes z"] },
      ] },
    { say: "`E` and `F` accept `z`, so `z` is chosen. But `x` was already chosen: DPaxos chose two values.",
      do: [
        { op: "msg", from: "p3", to: ["E", "F"], label: "propose(2, z)" },
        { op: "set", id: "E", lines: ["z in 2", "1:{G,H}", "2:{E,F}"] },
        { op: "set", id: "F", lines: ["z in 2", "1:{G,H}"] },
        { op: "mark", id: "E", state: "wrong" },
        { op: "mark", id: "F", state: "wrong" },
      ] },
  ],
};
export default scene;
