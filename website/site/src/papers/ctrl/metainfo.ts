// Section 3.3.1, "Metainfo": our example of the sentence "recovering metainfo
// obliviously from other nodes could violate safety".
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "The metainfo of another node is a wrong answer",
  grid: [2, 2],
  marks: { wrong: "two leaders in one epoch" },
  actors: [
    { id: "s1", kind: "server", label: "S1", at: [0, 0] },
    { id: "s2", kind: "server", label: "S2", at: [0, 1] },
    { id: "s3", kind: "server", label: "S3", at: [1, 1] },
  ],
  steps: [
    { say: "Our example of section 3.3.1: the metainfo of each node has its current epoch and its vote. All nodes are in epoch 2.",
      do: [
        { op: "set", id: "s1", lines: ["epoch 2"] },
        { op: "set", id: "s2", lines: ["epoch 2"] },
        { op: "set", id: "s3", lines: ["epoch 2"] },
      ] },
    { say: "`S2` is a candidate for epoch 3.",
      do: [{ op: "msg", from: "s2", to: "s1", label: "vote, epoch 3" }] },
    { say: "`S1` writes its vote in its metainfo and answers. With its own vote, `S2` has two of three and leads epoch 3.",
      do: [
        { op: "msg", from: "s1", to: "s2", label: "yes" },
        { op: "set", id: "s1", lines: ["epoch 3", "vote: S2"] },
        { op: "set", id: "s2", lines: ["epoch 3", "leader"] },
      ] },
    { say: "The metainfo of `S1` becomes faulty. Its vote is lost, and only `S1` had this fact as its own.",
      do: [{ op: "set", id: "s1", lines: ["epoch ?", "vote: ?"] }] },
    { say: "`S1` takes the metainfo of `S3`. `S3` is still in epoch 2, so `S1` now believes that it gave no vote in epoch 3.",
      do: [{ op: "msg", from: "s3", to: "s1", label: "my metainfo" }, { op: "set", id: "s1", lines: ["epoch 2"] }] },
    { say: "`S3` is a candidate for epoch 3 too, and it asks `S1`.",
      do: [{ op: "msg", from: "s3", to: "s1", label: "vote, epoch 3" }] },
    { say: "`S1` votes a second time in epoch 3. `S2` and `S3` are both leaders of this epoch, and safety is lost.",
      do: [
        { op: "msg", from: "s1", to: "s3", label: "yes" },
        { op: "set", id: "s1", lines: ["epoch 3", "vote: S3"] },
        { op: "set", id: "s3", lines: ["epoch 3", "leader"] },
        { op: "mark", id: "s2", state: "wrong" },
        { op: "mark", id: "s3", state: "wrong" },
      ] },
  ],
};
export default scene;
