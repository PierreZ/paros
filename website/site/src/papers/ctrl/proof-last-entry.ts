// Appendix A, the proof of Theorem A.1, Case 1: two histories that give the same log.
import type { Cell, Op, Scene } from "../../papers";

const log = (h: "cr" | "co", entry: string, id: string, bad = false): Op[] => {
  const c = (label: string, faulty = false): Cell => (label ? { label, ...(faulty && { state: "faulty" as const }) } : { label: "", state: "empty" });
  return [{ op: "slots", id: `${h}e`, cells: [c(entry, bad)] }, { op: "slots", id: `${h}i`, cells: [c(id)] }];
};

const scene: Scene = {
  title: "Two histories, one log",
  grid: [3, 3],
  marks: { wrong: "wrong for one history" },
  actors: [
    { id: "cr", kind: "log", label: "crash", at: [0, 0] },
    { id: "co", kind: "log", label: "corruption", at: [2, 0] },
    { id: "cre", kind: "log", label: "entries", at: [0, 1] },
    { id: "coe", kind: "log", label: "entries", at: [2, 1] },
    { id: "M", kind: "log", label: "M", at: [1, 1], hidden: true },
    { id: "cri", kind: "log", label: "ids", at: [0, 2] },
    { id: "coi", kind: "log", label: "ids", at: [2, 2] },
  ],
  groups: [
    { id: "L1", title: "log L1", members: ["cre", "cri"] },
    { id: "L2", title: "log L2", members: ["coe", "coi"] },
  ],
  steps: [
    { say: "The construction of Appendix A, Case 1. Both histories start with an empty log and run the same transaction `t1`.",
      do: [...log("cr", "", ""), ...log("co", "", ""), { op: "set", id: "cr", lines: ["t1"] }, { op: "set", id: "co", lines: ["t1"] }] },
    { say: "On the left, a crash comes just before the `fsync`. The identifier `id1` is on the disk, with only a part of `e1`: this part is `e1'`.",
      do: [...log("cr", "e1'", "id1", true), { op: "set", id: "cr", lines: ["t1, cut by", "a crash"] }] },
    { say: "On the right, `t1` is complete. Both `e1` and `id1` are on the disk.",
      do: [...log("co", "e1", "id1")] },
    { say: "Then a corruption changes `e1` into the same `e1'`.",
      do: [...log("co", "e1'", "id1", true), { op: "set", id: "co", lines: ["t1, then a", "corruption"] }] },
    { say: "The two logs are equal: `L1 = L2`. Suppose that a deterministic algorithm `M` finds which event happened.",
      do: [{ op: "show", id: "M" }] },
    { say: "`M` gets the initial log, the final log and the sequence of transactions. These three are the same on both sides.",
      do: [{ op: "msg", from: "cre", to: "M", label: "L1" }, { op: "msg", from: "coe", to: "M", label: "L2" }] },
    { say: "The same input gives the same answer, and one of the two histories makes it wrong. So no such `M` exists.",
      do: [{ op: "mark", id: "M", state: "wrong" }, { op: "set", id: "M", lines: ["one answer"] }] },
  ],
};
export default scene;
