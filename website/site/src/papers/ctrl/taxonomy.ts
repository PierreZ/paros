// Section 2.3, Figure 1: the six scenarios, one in each step, with the results
// of Table 1.
import type { Scene } from "../../papers";

const ok = (l: string) => ({ label: l, state: "chosen" as const });
const bad = (l: string) => ({ label: l, state: "faulty" as const });
const full = [ok("1"), ok("2"), ok("3")];
/** A log with entry `n` faulty. */
const faulty = (n: number) => full.map((c, k) => (k === n - 1 ? bad(c.label) : c));
const none = { label: "", state: "empty" as const };
const lag = [none, none, none];

/** The logs of S1 to S5, and the nodes that are down. */
const scenario = (logs: (typeof full | typeof lag)[], down: string[] = []) => logs.flatMap((cells, k) => {
  const id = `s${k + 1}`;
  return [
    { op: "slots" as const, id, cells },
    { op: "mark" as const, id, state: down.includes(id) ? "down" as const : "idle" as const },
  ];
});

const scene: Scene = {
  title: "The six scenarios of Figure 1",
  grid: [1, 5],
  actors: [
    { id: "s1", kind: "server", label: "S1", at: [0, 0] },
    { id: "s2", kind: "server", label: "S2", at: [0, 1] },
    { id: "s3", kind: "server", label: "S3", at: [0, 2] },
    { id: "s4", kind: "server", label: "S4", at: [0, 3] },
    { id: "s5", kind: "server", label: "S5", at: [0, 4] },
  ],
  steps: [
    { say: "Figure 1 (i): entry 1 is faulty on `S1`, and `S4` and `S5` are down. Crash, MarkNonVoting, Reconfigure and BFT are unavailable; NoDetection returns corrupted data, here and in all six.",
      do: scenario([faulty(1), full, full, full, full], ["s4", "s5"]) },
    { say: "(ii): the same fault, and `S4` and `S5` are lagging. Truncate and DeleteRebuild can lose the committed entries.",
      do: scenario([faulty(1), full, full, lag, lag]) },
    { say: "(iii): two faults in different entries, and `S5` is down. The same four approaches as in (i) are unavailable.",
      do: scenario([faulty(1), faulty(2), full, full, full], ["s5"]) },
    { say: "(iv): two faults, and `S5` is lagging. Truncate and DeleteRebuild can lose data, and BFT is unavailable.",
      do: scenario([faulty(1), faulty(2), full, full, lag]) },
    { say: "(v): all nodes are up, but three of them have one fault each. No approach of today is correct.",
      do: scenario([faulty(1), faulty(2), faulty(3), full, full]) },
    { say: "(vi): each node has one fault, and each entry still has a correct copy. Only CTRL is correct here, and it is correct in all six.",
      do: scenario([faulty(1), faulty(2), faulty(3), faulty(1), faulty(2)]) },
  ],
};
export default scene;
