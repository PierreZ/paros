// Section 5.1.1, "Faults with Crashed and Lagging Nodes": the example state
// S1:[a1,_,_], S2:[b2,c3,_], S3:[b2,_,_], and its recovery. The messages are those
// of section 3.4.3.
import type { Scene } from "../../papers";

const none = { label: "", state: "empty" as const };
const ok = (l: string) => ({ label: l, state: "chosen" as const });
const bad = (l: string) => ({ label: l, state: "faulty" as const });

const scene: Scene = {
  title: "The example state, and its recovery",
  grid: [3, 2],
  actors: [
    { id: "s2", kind: "server", label: "S2", at: [1, 0] },
    { id: "s1", kind: "server", label: "S1", at: [0, 1] },
    { id: "s3", kind: "server", label: "S3", at: [2, 1] },
  ],
  steps: [
    { say: "The example of section 5.1.1. In epoch 1, `S1` appends `a` at index 1.",
      do: [
        { op: "slots", id: "s1", cells: [{ label: "a¹" }, none, none] },
        { op: "slots", id: "s2", cells: [none, none, none] },
        { op: "slots", id: "s3", cells: [none, none, none] },
      ] },
    { say: "`S1` crashes. No other node has `a`.",
      do: [{ op: "mark", id: "s1", state: "down" }] },
    { say: "In epoch 2, `S2` appends `b` at index 1.",
      do: [{ op: "slots", id: "s2", cells: [{ label: "b²" }, none, none] }] },
    { say: "`S2` replicates `b` to `S3`. Two of three nodes have it, so `b` is committed.",
      do: [
        { op: "msg", from: "s2", to: "s3", label: "b²" },
        { op: "slots", id: "s2", cells: [ok("b²"), none, none] },
        { op: "slots", id: "s3", cells: [ok("b²"), none, none] },
      ] },
    { say: "`S2` and `S3` crash.",
      do: [{ op: "mark", id: "s2", state: "down" }, { op: "mark", id: "s3", state: "down" }] },
    { say: "They recover. In epoch 3, `S2` appends `c` at index 2.",
      do: [
        { op: "mark", id: "s2", state: "idle" },
        { op: "mark", id: "s3", state: "idle" },
        { op: "slots", id: "s2", cells: [ok("b²"), { label: "c³" }, none] },
      ] },
    { say: "`S2` crashes before it replicates `c`. This is the example state: index 1 has two epochs, and `a` and `c` are not committed.",
      do: [{ op: "mark", id: "s2", state: "down" }] },
    { say: "The test corrupts `a` on `S1`, and `b` and `c` on `S2`. Only the copy of `b` on `S3` is intact.",
      do: [
        { op: "slots", id: "s1", cells: [bad("a¹"), none, none] },
        { op: "slots", id: "s2", cells: [bad("b²"), bad("c³"), none] },
      ] },
    { say: "The nodes start again, and `S2` is elected leader.",
      do: [
        { op: "mark", id: "s1", state: "idle" },
        { op: "mark", id: "s2", state: "idle" },
        { op: "set", id: "s2", lines: ["leader"] },
      ] },
    { say: "`S2` asks the other nodes for its two faulty entries, by epoch and index (section 3.4.3).",
      do: [{ op: "msg", from: "s2", to: ["s1", "s3"], label: "⟨2,1⟩ ⟨3,2⟩ ?" }] },
    { say: "`S3` has `b`. `S1` has neither of the two entries, because its entry at index 1 is from epoch 1.",
      do: [
        { op: "msg", from: "s3", to: "s2", label: "b: have" },
        { op: "msg", from: "s1", to: "s2", label: "b: dontHave" },
      ] },
    { say: "`S2` fixes `b` from `S3`. It must, because `b` is committed.",
      do: [{ op: "slots", id: "s2", cells: [ok("b²"), bad("c³"), none] }] },
    { say: "For `c`, both nodes answer `dontHave`.",
      do: [{ op: "msg", from: "s1", to: "s2", label: "c: dontHave" }, { op: "msg", from: "s3", to: "s2", label: "c: dontHave" }] },
    { say: "So `c` is not committed and cannot be recovered, and `S2` discards it.",
      do: [{ op: "slots", id: "s2", cells: [ok("b²"), none, none] }] },
    { say: "`S2` tells `S1` to discard `a`, which is not committed.",
      do: [
        { op: "msg", from: "s2", to: "s1", label: "discard ⟨1,1⟩" },
        { op: "slots", id: "s1", cells: [none, none, none] },
      ] },
    { say: "`S2` replicates the correct entry `b` to `S1`. The three logs are now equal and correct.",
      do: [
        { op: "msg", from: "s2", to: "s1", label: "b²" },
        { op: "slots", id: "s1", cells: [ok("b²"), none, none] },
      ] },
  ],
};
export default scene;
