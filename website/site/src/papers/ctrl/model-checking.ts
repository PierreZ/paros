// Section 5.1.1, "Model Checking": the paper says that a smaller number of dontHave
// responses gives a safety violation. The run with five nodes is our example.
import type { Scene } from "../../papers";

const none = { label: "", state: "empty" as const };
const a = { label: "a", state: "chosen" as const };
const x = { label: "x²", state: "chosen" as const };

const scene: Scene = {
  title: "A number that is too small",
  grid: [4, 2],
  marks: { wrong: "committed entry lost" },
  actors: [
    { id: "s1", kind: "server", label: "S1", at: [1, 0] },
    { id: "s2", kind: "server", label: "S2", at: [0, 1] },
    { id: "s3", kind: "server", label: "S3", at: [1, 1] },
    { id: "s4", kind: "server", label: "S4", at: [2, 1] },
    { id: "s5", kind: "server", label: "S5", at: [3, 1] },
  ],
  steps: [
    { say: "Our example with five nodes. Entry `a` is committed at index 1 on `S1`, `S4` and `S5`, and `S2` and `S3` lag.",
      do: [
        { op: "slots", id: "s1", cells: [a] },
        { op: "slots", id: "s2", cells: [none] },
        { op: "slots", id: "s3", cells: [none] },
        { op: "slots", id: "s4", cells: [a] },
        { op: "slots", id: "s5", cells: [a] },
      ] },
    { say: "`S1` is the leader of epoch 2, and its copy of `a` is faulty.",
      do: [
        { op: "set", id: "s1", lines: ["leader"] },
        { op: "slots", id: "s1", cells: [{ label: "a", state: "faulty" }] },
      ] },
    { say: "`S1` asks all followers for the entry. The queries to `S4` and `S5` are lost.",
      do: [
        { op: "msg", from: "s1", to: ["s2", "s3"], label: "⟨1,1⟩ ?" },
        { op: "msg", from: "s1", to: ["s4", "s5"], label: "⟨1,1⟩ ?", lost: true },
      ] },
    { say: "`S2` and `S3` do not have it. The rule of the paper needs three `dontHave` responses of five nodes, so `S1` must wait.",
      do: [
        { op: "msg", from: "s2", to: "s1", label: "dontHave" },
        { op: "msg", from: "s3", to: "s1", label: "dontHave" },
        { op: "set", id: "s1", lines: ["leader", "2 of 3"] },
      ] },
    { say: "Now the tweak: two responses are sufficient. `S1` concludes that `a` is not committed, and discards it.",
      do: [{ op: "set", id: "s1", lines: ["leader", "2 of 2"] }, { op: "slots", id: "s1", cells: [none] }] },
    { say: "`S1` commits the new entry `x` at index 1, on a majority of the nodes.",
      do: [
        { op: "msg", from: "s1", to: ["s2", "s3"], label: "x²" },
        { op: "slots", id: "s1", cells: [x] },
        { op: "slots", id: "s2", cells: [x] },
        { op: "slots", id: "s3", cells: [x] },
      ] },
    { say: "This is a safety violation: `a` was committed at the same index. The two silent nodes had it.",
      do: [{ op: "mark", id: "s1", state: "wrong" }] },
    { say: "Three responses can never come for a committed entry. At least three nodes have it, so at most two do not." },
  ],
};
export default scene;
