// Section 2.3, "MarkNonVoting": the paper tells the lost promise in three
// sentences and footnote 2. The nodes, the epochs and the entries are ours.
import type { Scene } from "../../papers";

const no = { label: "", state: "empty" as const };
const a = { label: "a" }, A = { label: "a", state: "chosen" as const };
const b = { label: "b" }, B = { label: "b", state: "chosen" as const };
const c = { label: "c²" }, C = { label: "c²", state: "chosen" as const };

const scene: Scene = {
  title: "A lost promise loses a committed entry",
  grid: [3, 2],
  marks: { wrong: "committed entry overwritten" },
  actors: [
    { id: "s1", kind: "server", label: "S1", at: [0, 0] },
    { id: "s5", kind: "server", label: "S5", at: [2, 0] },
    { id: "s2", kind: "server", label: "S2", at: [0, 1] },
    { id: "s3", kind: "server", label: "S3", at: [1, 1] },
    { id: "s4", kind: "server", label: "S4", at: [2, 1] },
  ],
  steps: [
    { say: "Our example of the paper's text: `S1` leads epoch 1, and `S5` wants to lead epoch 2. All nodes accept entries of epoch 1.",
      do: [
        { op: "set", id: "s1", lines: ["leads epoch 1"] },
        ...["s1", "s2", "s3", "s4", "s5"].map((id) => ({ op: "slots" as const, id, cells: [no, no] })),
      ] },
    { say: "`S5` asks `S3` for a promise: accept nothing below epoch 2.",
      do: [
        { op: "msg", from: "s5", to: "s3", label: "epoch 2?" },
        { op: "set", id: "s3", lines: ["promise: 2"] },
      ] },
    { do: [
      { op: "msg", from: "s3", to: "s5", label: "promise 2" },
      { op: "set", id: "s5", lines: ["promised by", "S3, S5"] },
    ] },
    { say: "`S3` finds a storage fault. It deletes all its data, and the promise with it, and it becomes non-voting.",
      do: [{ op: "set", id: "s3", lines: ["no promise", "non-voting"] }] },
    { say: "`S1` does not know of epoch 2. It replicates entry `a` at index 1.",
      do: [
        { op: "msg", from: "s1", to: ["s2", "s4"], label: "1 = a" },
        { op: "slots", id: "s1", cells: [a, no] },
        { op: "slots", id: "s2", cells: [a, no] },
        { op: "slots", id: "s4", cells: [a, no] },
      ] },
    { say: "`S1`, `S2` and `S4` are a majority, so `a` is committed.",
      do: [
        { op: "msg", from: "s2", to: "s1", label: "accepted" },
        { op: "msg", from: "s4", to: "s1", label: "accepted" },
        { op: "slots", id: "s1", cells: [A, no] },
        { op: "slots", id: "s2", cells: [A, no] },
        { op: "slots", id: "s4", cells: [A, no] },
      ] },
    { say: "`S3` observes this round of consensus and gets the data. By the rule, it can vote again.",
      do: [
        { op: "msg", from: "s1", to: "s3", label: "committed: a" },
        { op: "slots", id: "s3", cells: [A, no] },
        { op: "set", id: "s3", lines: ["no promise", "votes"] },
      ] },
    { say: "`S5` now asks `S4` for its promise.",
      do: [
        { op: "msg", from: "s5", to: "s4", label: "epoch 2?" },
        { op: "set", id: "s4", lines: ["promise: 2"] },
      ] },
    { say: "`S5` counts three promises and leads epoch 2. It knows `a`, and believes that `S3` accepts nothing more from `S1`.",
      do: [
        { op: "msg", from: "s4", to: "s5", label: "promise 2, 1 = a" },
        { op: "slots", id: "s5", cells: [A, no] },
        { op: "set", id: "s5", lines: ["leads epoch 2", "S3, S4, S5"] },
      ] },
    { say: "The old leader `S1` sends entry `b` for index 2. `S3` forgot its promise, so it accepts.",
      do: [
        { op: "msg", from: "s1", to: ["s2", "s3"], label: "2 = b" },
        { op: "slots", id: "s1", cells: [A, b] },
        { op: "slots", id: "s2", cells: [A, b] },
        { op: "slots", id: "s3", cells: [A, b] },
      ] },
    { say: "`S1`, `S2` and `S3` are a majority, so `b` is committed.",
      do: [
        { op: "msg", from: "s2", to: "s1", label: "accepted" },
        { op: "msg", from: "s3", to: "s1", label: "accepted" },
        { op: "slots", id: "s1", cells: [A, B] },
        { op: "slots", id: "s2", cells: [A, B] },
        { op: "slots", id: "s3", cells: [A, B] },
      ] },
    { say: "For `S5`, index 2 is free. It sends its own entry `c`, and `S3` replaces `b`.",
      do: [
        { op: "msg", from: "s5", to: ["s3", "s4"], label: "2 = c²" },
        { op: "set", id: "s3", lines: ["promise: 2"] },
        { op: "slots", id: "s5", cells: [A, c] },
        { op: "slots", id: "s3", cells: [A, c] },
        { op: "slots", id: "s4", cells: [A, c] },
      ] },
    { say: "`c` is committed in epoch 2 at the index where `b` was committed. The committed entry `b` is overwritten.",
      do: [
        { op: "msg", from: "s3", to: "s5", label: "accepted" },
        { op: "msg", from: "s4", to: "s5", label: "accepted" },
        { op: "slots", id: "s5", cells: [A, C] },
        { op: "slots", id: "s3", cells: [A, C] },
        { op: "slots", id: "s4", cells: [A, C] },
        { op: "mark", id: "s3", state: "wrong" },
      ] },
  ],
};
export default scene;
