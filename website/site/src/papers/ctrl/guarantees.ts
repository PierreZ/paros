// Section 3.2: the three guarantees, on our example with five nodes. S1 is the leader.
import type { Cell, Op, Scene } from "../../papers";

const a: Cell = { label: "a", state: "chosen" };
const b: Cell = { label: "b", state: "chosen" };
const bad: Cell = { label: "b", state: "faulty" };
const no: Cell = { label: "", state: "empty" };
const logs = (...second: Cell[]): Op[] => second.map((c, i) => ({ op: "slots", id: `s${i + 1}`, cells: [a, c] }));

const scene: Scene = {
  title: "Recover, wait, or decide early",
  grid: [1, 5],
  actors: [0, 1, 2, 3, 4].map((i) => ({ id: `s${i + 1}`, kind: "server" as const, label: `S${i + 1}`, at: [0, i] as [number, number] })),
  steps: [
    { say: "Our example of section 3.2: entry `b` is committed on `S1`, `S2` and `S3`. Two of its copies are now faulty.",
      do: [...logs(bad, bad, b, no, no), { op: "set", id: "s1", lines: ["leader"] }] },
    { say: "The first guarantee: one correct copy exists, on `S3`. The entry is recovered from it.",
      do: logs(b, b, b, no, no) },
    { say: "The same faults, but `S3` is down. No node that is up has a correct copy of `b`.",
      do: [...logs(bad, bad, b, no, no), { op: "mark", id: "s3", state: "down" }] },
    { say: "The system waits for `b` to be fixed. It does not lose the entry, and it does not put another entry there.",
      do: [{ op: "set", id: "s1", lines: ["leader, waits"] }] },
    { say: "`S3` comes back with its correct copy, and `b` is recovered.",
      do: [{ op: "mark", id: "s3", state: "idle" }, { op: "set", id: "s1", lines: ["leader"] }, ...logs(b, b, b, no, no)] },
    { say: "The second guarantee: all copies of `b` are faulty, which is unlikely. The system correctly remains unavailable.",
      do: [...logs(bad, bad, bad, no, no), { op: "set", id: "s1", lines: ["leader, unavailable"] }] },
    { say: "The third guarantee is for an uncommitted item. Only `S1` got `b`, and its copy is faulty.",
      do: [...logs(bad, no, no, no, no), { op: "set", id: "s1", lines: ["leader"] }] },
    { say: "The system decides about `b` as early as possible. Here it discards `b`, and stays available.",
      do: [{ op: "slots", id: "s1", cells: [a, no] }] },
  ],
};
export default scene;
