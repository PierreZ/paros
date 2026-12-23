// Section 2.3, "Crash", with the logs of Figure 1 (v).
import type { Scene } from "../../papers";

const ok = (l: string) => ({ label: l, state: "chosen" as const });
const bad = (l: string) => ({ label: l, state: "faulty" as const });
const full = [ok("1"), ok("2"), ok("3")];
/** A log with entry `n` faulty. */
const faulty = (n: number) => full.map((c, k) => (k === n - 1 ? bad(c.label) : c));

const scene: Scene = {
  title: "Three small faults in different entries",
  grid: [1, 5],
  actors: [
    { id: "s1", kind: "server", label: "S1", at: [0, 0] },
    { id: "s2", kind: "server", label: "S2", at: [0, 1] },
    { id: "s3", kind: "server", label: "S3", at: [0, 2] },
    { id: "s4", kind: "server", label: "S4", at: [0, 3] },
    { id: "s5", kind: "server", label: "S5", at: [0, 4] },
  ],
  steps: [
    { say: "Figure 1 (v): all five nodes are up. `S1`, `S2` and `S3` each have one faulty entry, and it is a different one.",
      do: [
        { op: "slots", id: "s1", cells: faulty(1) },
        { op: "slots", id: "s2", cells: faulty(2) },
        { op: "slots", id: "s3", cells: faulty(3) },
        { op: "slots", id: "s4", cells: full },
        { op: "slots", id: "s5", cells: full },
      ] },
    { say: "Each entry has four correct copies.",
      do: [
        { op: "set", id: "s4", lines: ["all correct"] },
        { op: "set", id: "s5", lines: ["all correct"] },
      ] },
    { say: "But each of the three nodes finds its own fault and crashes. The majority is down, and the system is unavailable.",
      do: [
        { op: "mark", id: "s1", state: "down" },
        { op: "mark", id: "s2", state: "down" },
        { op: "mark", id: "s3", state: "down" },
      ] },
  ],
};
export default scene;
