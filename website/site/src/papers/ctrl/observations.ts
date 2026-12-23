// Section 3, "Leader Completeness": our example with three nodes. A lagging node
// cannot win an election, so the winner has all committed data.
import type { Scene } from "../../papers";

const ok = (l: string) => ({ label: l, state: "chosen" as const });
const no = { label: "", state: "empty" as const };

const scene: Scene = {
  title: "A lagging node does not win the election",
  grid: [2, 2],
  actors: [
    { id: "s1", kind: "server", label: "S1", at: [0, 0] },
    { id: "s2", kind: "server", label: "S2", at: [0, 1] },
    { id: "s3", kind: "server", label: "S3", at: [1, 1] },
  ],
  steps: [
    { say: "Our example of section 3: `S1` is the leader of epoch 1, and entry `a` is on all nodes. The pair ⟨epoch 1, index 1⟩ names `a` and no other entry.",
      do: [
        { op: "set", id: "s1", lines: ["leader, epoch 1"] },
        { op: "slots", id: "s1", cells: [ok("a"), no, no] },
        { op: "slots", id: "s2", cells: [ok("a"), no, no] },
        { op: "slots", id: "s3", cells: [ok("a"), no, no] },
      ] },
    { say: "All updates go through the leader. `S1` appends `b` at index 2, and the copy for `S3` is lost.",
      do: [
        { op: "msg", from: "s1", to: "s2", label: "append b" },
        { op: "msg", from: "s1", to: "s3", label: "append b", lost: true },
        { op: "slots", id: "s1", cells: [ok("a"), { label: "b" }, no] },
        { op: "slots", id: "s2", cells: [ok("a"), { label: "b" }, no] },
      ] },
    { say: "`S2` has `b` on its disk. Two of three nodes have the entry, so it is committed.",
      do: [
        { op: "msg", from: "s2", to: "s1", label: "ok" },
        { op: "slots", id: "s1", cells: [ok("a"), ok("b"), no] },
        { op: "slots", id: "s2", cells: [ok("a"), ok("b"), no] },
      ] },
    { say: "The leader crashes.", do: [{ op: "mark", id: "s1", state: "down" }, { op: "set", id: "s1", lines: [] }] },
    { say: "`S3` is a candidate for epoch 2, and it does not have `b`.",
      do: [{ op: "set", id: "s3", lines: ["candidate"] }, { op: "msg", from: "s3", to: "s2", label: "vote for me" }] },
    { say: "`S2` has more up-to-date data than the candidate, so it does not vote for `S3`. One vote is no majority.",
      do: [{ op: "msg", from: "s2", to: "s3", label: "no" }, { op: "set", id: "s3", lines: [] }] },
    { say: "`S2` is a candidate for epoch 3.",
      do: [{ op: "set", id: "s2", lines: ["candidate"] }, { op: "msg", from: "s2", to: "s3", label: "vote for me" }] },
    { say: "`S3` votes, and `S2` is the leader of epoch 3. It has all the committed data, because it won a majority.",
      do: [{ op: "msg", from: "s3", to: "s2", label: "yes" }, { op: "set", id: "s2", lines: ["leader, epoch 3"] }] },
    { say: "The leader sends `b` to `S3`, and appends `c` in its own epoch. The pair ⟨epoch 3, index 3⟩ names `c`.",
      do: [
        { op: "msg", from: "s2", to: "s3", label: "append b, c³" },
        { op: "slots", id: "s2", cells: [ok("a"), ok("b"), { label: "c³" }] },
        { op: "slots", id: "s3", cells: [ok("a"), ok("b"), { label: "c³" }] },
      ] },
  ],
};
export default scene;
