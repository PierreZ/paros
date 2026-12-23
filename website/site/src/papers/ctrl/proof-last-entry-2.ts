// Appendix A, Theorem A.1, Case 2, on our example with two transactions (n = 2, i = 1).
import type { Cell, Op, Scene } from "../../papers";

const no: Cell = { label: "", state: "empty" };
const row = (id: string, ...cells: Cell[]): Op => ({ op: "slots", id, cells });
const lines = (id: string, l: string): Op => ({ op: "set", id, lines: [l] });

const scene: Scene = {
  title: "Before the last entry, the logs are different",
  grid: [1, 3],
  marks: { chosen: "different from the first log" },
  actors: [
    { id: "co", kind: "log", label: "corruption", at: [0, 0] },
    { id: "c2", kind: "log", label: "crash in t2", at: [0, 1] },
    { id: "c1", kind: "log", label: "crash in t1", at: [0, 2] },
  ],
  steps: [
    { say: "Our example of Case 2: two transactions append `e1` and `e2`. Then `e1`, which is not the last entry, is corrupted.",
      do: [
        row("co", { label: "e1'", state: "faulty" }, { label: "e2" }),
        lines("co", "e1 corrupted later"),
        row("c2", no, no), row("c1", no, no),
      ] },
    { say: "Can a crash give the same log? A crash in `t2` can cut only `e2`, and `e1` stays correct: another log.",
      do: [row("c2", { label: "e1" }, { label: "e2'", state: "faulty" }), lines("c2", "e1 is correct"), { op: "mark", id: "c2", state: "chosen" }] },
    { say: "A crash in `t1` can cut `e1`, but then no later entry is in the log: another log again. For `t2` to run later, the recovery must first fix `e1` (our reading).",
      do: [row("c1", { label: "e1'", state: "faulty" }, no), lines("c1", "e2 is absent"), { op: "mark", id: "c1", state: "chosen" }] },
    { say: "No crash gives the first log, so the cause was a corruption." },
  ],
};
export default scene;
