// Section 8.4: which component is the bottleneck after each step, and why the
// third replica does not help. The acceptors are not drawn.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "Where the bottleneck goes",
  grid: [3, 3],
  actors: [
    { id: "p1", kind: "leader", label: "p1", at: [1, 0] },
    { id: "l1", kind: "proxy-leader", label: "l1", at: [0, 1] },
    { id: "l2", kind: "proxy-leader", label: "l2", at: [1, 1] },
    { id: "ln", kind: "proxy-leader", label: "more", at: [2, 1], hidden: true },
    { id: "r1", kind: "replica", label: "r1", at: [0, 2] },
    { id: "r2", kind: "replica", label: "r2", at: [1, 2] },
    { id: "r3", kind: "replica", label: "r3", at: [2, 2], hidden: true },
  ],
  marks: { hot: "bottleneck" },
  steps: [
    { say: "After the split, the 2 proxy leaders are the bottleneck (section 8.4). The acceptors are not drawn: they are never the bottleneck in this test.",
      do: [
        { op: "mark", id: "l1", state: "hot" },
        { op: "mark", id: "l2", state: "hot" },
      ] },
    { say: "A proxy leader sends each chosen command to every replica: here, 2 messages.",
      do: [
        { op: "msg", from: "l1", to: ["r1", "r2"], label: "chosen⟨0, x⟩" },
        { op: "set", id: "l1", lines: ["2 msgs"] },
      ] },
    { say: "The paper goes to 7 proxy leaders. Each one has less work, and the bottleneck moves to the replicas (section 8.4).",
      do: [
        { op: "show", id: "ln" },
        { op: "set", id: "ln", lines: ["7 in all"] },
        { op: "mark", id: "l1", state: "idle" },
        { op: "mark", id: "l2", state: "idle" },
        { op: "set", id: "l1", lines: [] },
        { op: "mark", id: "r1", state: "hot" },
        { op: "mark", id: "r2", state: "hot" },
      ] },
    { say: "So the paper adds a third replica (section 8.4).",
      do: [
        { op: "show", id: "r3" },
        { op: "mark", id: "r3", state: "new" },
      ] },
    { say: "But now a proxy leader sends each command to one more replica: 3 messages in place of 2.",
      do: [
        { op: "msg", from: "l1", to: ["r1", "r2", "r3"], label: "chosen⟨1, y⟩" },
        { op: "set", id: "l1", lines: ["3 msgs"] },
      ] },
    { say: "The proxy leaders have more work, and they are the bottleneck again. The new replica gives nothing yet.",
      do: [
        { op: "mark", id: "r1", state: "idle" },
        { op: "mark", id: "r2", state: "idle" },
        { op: "mark", id: "r3", state: "idle" },
        { op: "mark", id: "l1", state: "hot" },
        { op: "mark", id: "l2", state: "hot" },
        { op: "mark", id: "ln", state: "hot" },
      ] },
    { say: "The paper goes to 10 proxy leaders. The authors found by test that the leader is now the bottleneck, and there is only one leader (section 8.4).",
      do: [
        { op: "set", id: "ln", lines: ["10 in all"] },
        { op: "set", id: "l1", lines: [] },
        { op: "mark", id: "l1", state: "idle" },
        { op: "mark", id: "l2", state: "idle" },
        { op: "mark", id: "ln", state: "idle" },
        { op: "mark", id: "p1", state: "hot" },
      ] },
  ],
};
export default scene;
