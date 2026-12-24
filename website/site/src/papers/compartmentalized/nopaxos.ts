// Section 9, "NoPaxos". The numbers 7 and 8 are examples.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "A switch gives the order",
  grid: [3, 2],
  actors: [
    { id: "c", kind: "client", label: "c1", at: [0, 0] },
    { id: "sw", kind: "log", label: "switch", at: [2, 0] },
    { id: "v1", kind: "log", label: "r1", at: [0, 1] },
    { id: "v2", kind: "log", label: "r2", at: [1, 1] },
    { id: "v3", kind: "log", label: "r3", at: [2, 1] },
  ],
  groups: [
    { id: "NO", title: "NoPaxos", members: ["v1", "v2", "v3"] },
  ],
  steps: [
    { say: "NoPaxos has one central sequencer, on a network switch. It gives each command a number.",
      do: [
        { op: "set", id: "sw", lines: ["next: 7"] },
      ] },
    { say: "A client sends its command `x` to the switch, not to a leader.",
      do: [
        { op: "msg", from: "c", to: "sw", label: "x" },
        { op: "set", id: "sw", lines: ["x is 7", "next: 8"] },
      ] },
    { say: "The switch broadcasts the command with its number.",
      do: [
        { op: "msg", from: "sw", to: ["v1", "v2", "v3"], label: "7: x" },
        { op: "set", id: "v1", lines: ["7: x"] },
        { op: "set", id: "v2", lines: ["7: x"] },
        { op: "set", id: "v3", lines: ["7: x"] },
      ] },
    { say: "The replicas execute it speculatively: before it is final.",
      do: [
        { op: "set", id: "v1", lines: ["7: x", "executed"] },
        { op: "set", id: "v2", lines: ["7: x", "executed"] },
        { op: "set", id: "v3", lines: ["7: x", "executed"] },
      ] },
    { say: "Then they answer the client.",
      do: [
        { op: "msg", from: "v1", to: "c", label: "result" },
        { op: "msg", from: "v2", to: "c", label: "result" },
        { op: "msg", from: "v3", to: "c", label: "result" },
        { op: "set", id: "c", lines: ["3 results"] },
      ] },
    { say: "No leader orders or broadcasts the commands. The switch does this work in hardware, and proxy leaders are the answer of the paper in software.",
      do: [
        { op: "set", id: "sw", lines: ["orders", "broadcasts"] },
      ] },
  ],
};
export default scene;
