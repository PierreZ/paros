// Why a write is chosen in every log entry up to k. The history is G (Figure 15
// of the paper); the log and the replica are our drawing.
import type { Cell, StageScene } from "../../papers";

/** The five log entries of `r1`: "0" to "4" before a write is chosen in them. */
const log = (executed: number, ...labels: string[]) => ({
  op: "slots" as const,
  id: "r1",
  cells: [0, 1, 2, 3, 4].map((i): Cell => {
    const label = labels[i];
    if (label === undefined) return { label: `${i}`, state: "empty" };
    if (label === "–") return { label, state: "hole" };
    return { label, state: i < executed ? "executed" : "chosen" };
  }),
});

const scene: StageScene = {
  title: "The log behind the history G",
  grid: [2, 2],
  actors: [
    { id: "c2", kind: "client", label: "c2", at: [0, 0] },
    { id: "c3", kind: "client", label: "c3", at: [1, 0] },
    { id: "r1", kind: "replica", label: "r1", at: [0, 1] },
  ],
  steps: [
    { say: "The paper draws only the clients of `G`: this log and this replica are our drawing. First, `w0` and `w1` are chosen in entries 0 and 1 (the requests are not drawn).",
      do: [
        log(0, "w0", "w1"),
        { op: "set", id: "r1", lines: ["executed: none"] },
        { op: "set", id: "c2", lines: ["waits for w1"] },
      ] },
    { say: "A replica executes commands in log order. To execute `w1` in entry 1, it first executes `w0` in entry 0.",
      do: [log(2, "w0", "w1"), { op: "set", id: "r1", lines: ["executed: 0, 1"] }] },
    { say: "Only then can `w1` complete. So a complete write shows that all writes with a smaller index are chosen.",
      do: [{ op: "msg", from: "r1", to: "c2", label: "result of w1" }, { op: "set", id: "c2", lines: ["w1 complete"] }] },
    { say: "A client has at most one open operation. So only now does `c2` send `w2`, which is chosen in entry 2, and `c3` waits for its read `r2`.",
      do: [
        log(2, "w0", "w1", "w2"),
        { op: "set", id: "c2", lines: ["waits for w2"] },
        { op: "set", id: "c3", lines: ["waits for r2"] },
      ] },
    { say: "The read `r2` reads from entry 2. So the replica must execute the write in entry 2 before it answers.",
      do: [log(3, "w0", "w1", "w2"), { op: "set", id: "r1", lines: ["executed: 0, 1, 2"] }] },
    { say: "The read completes. Again, all writes with a smaller index are chosen.",
      do: [{ op: "msg", from: "r1", to: "c3", label: "result of r2" }, { op: "set", id: "c3", lines: ["r2 complete"] }] },
    { say: "Then `c3` sends `w4`. Now a write is chosen in entries 0, 1, 2 and 4, and entry 3 has no write.",
      do: [log(3, "w0", "w1", "w2", "–", "w4"), { op: "set", id: "c3", lines: ["waits for w4"] }] },
    { say: "Here `k = 2`. Execute the `k + 1 = 3` commands in log order: this gives the responses that we add for the pending `w0` and `w2`.",
      do: [{ op: "set", id: "r1", lines: ["results: w0, w1, w2"] }] },
    { say: "A replica executes in log order, so with no write in entry 3 it cannot execute `w4`, and `w4` has no result." },
  ],
};
export default scene;
