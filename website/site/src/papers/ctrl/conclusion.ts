// Section 8: what the authors did, and what is left.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "One approach, three classes of systems",
  grid: [3, 2],
  marks: { chosen: "applied and measured" },
  actors: [
    { id: "par", kind: "log", label: "PAR", at: [1, 0] },
    { id: "rsm", kind: "log", label: "RSM", at: [0, 1] },
    { id: "pb", kind: "log", label: "primary", at: [1, 1] },
    { id: "dy", kind: "log", label: "Dynamo", at: [2, 1] },
  ],
  steps: [
    { say: "Section 8: the recovery from storage faults in a distributed system is surprisingly hard. All these classes of systems are vulnerable.",
      do: [
        { op: "set", id: "par", lines: ["protocol-aware", "recovery"] },
        { op: "set", id: "rsm", lines: ["replicated state", "machines"] },
        { op: "set", id: "pb", lines: ["primary-backup", "systems"] },
        { op: "set", id: "dy", lines: ["Dynamo-style", "quorums"] },
      ] },
    { say: "The approach of the paper uses the knowledge of the protocol to repair a node correctly." },
    { say: "For replicated state machines the authors designed CTRL. Their experiments show that it recovers from a range of storage faults, with little overhead.",
      do: [
        { op: "msg", from: "par", to: "rsm", label: "CTRL" },
        { op: "mark", id: "rsm", state: "chosen" },
      ] },
    { say: "The two other classes are still vulnerable. The authors believe that the approach applies to them too.",
      do: [
        { op: "msg", from: "par", to: ["pb", "dy"], label: "not done yet", dashed: true },
        { op: "set", id: "pb", lines: ["primary-backup", "vulnerable"] },
        { op: "set", id: "dy", lines: ["Dynamo-style", "vulnerable"] },
      ] },
  ],
  paths: ["done", "left for later work"],
};
export default scene;
