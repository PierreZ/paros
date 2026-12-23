// Section 2.3, "Truncate", Figure 2: the sequence of events that loses entries 1, 2 and 3.
import type { Scene } from "../../papers";

const ok = (l: string) => ({ label: l, state: "chosen" as const });
const none = { label: "", state: "empty" as const };
const full = [ok("1"), ok("2"), ok("3")];
const lag = [none, none, none];
const xyz = [ok("x"), ok("y"), ok("z")];

const scene: Scene = {
  title: "A truncated log loses committed entries",
  grid: [1, 5],
  marks: { wrong: "committed entries lost" },
  actors: [
    { id: "s1", kind: "server", label: "S1", at: [0, 0] },
    { id: "s2", kind: "server", label: "S2", at: [0, 1] },
    { id: "s3", kind: "server", label: "S3", at: [0, 2] },
    { id: "s4", kind: "server", label: "S4", at: [0, 3] },
    { id: "s5", kind: "server", label: "S5", at: [0, 4] },
  ],
  steps: [
    { say: "Figure 2 (i): entries 1, 2 and 3 are committed, and `S1`, `S2` and `S3` have them. `S4` and `S5` are lagging, and `S2` is the leader.",
      do: [
        { op: "slots", id: "s1", cells: full },
        { op: "slots", id: "s2", cells: full },
        { op: "slots", id: "s3", cells: full },
        { op: "slots", id: "s4", cells: lag },
        { op: "slots", id: "s5", cells: lag },
        { op: "set", id: "s2", lines: ["leader"] },
      ] },
    { say: "Entry 1 becomes corrupted on the disk of `S1`.",
      do: [{ op: "slots", id: "s1", cells: [{ label: "1", state: "faulty" }, ok("2"), ok("3")] }] },
    { say: "(ii) `S1` reads its log and finds the bad checksum. It truncates: it drops entry 1 and all entries after it.",
      do: [{ op: "slots", id: "s1", cells: lag }] },
    { say: "`S2` and `S3` crash. Three of five nodes are up, and none of them has entry 1, 2 or 3.",
      do: [
        { op: "mark", id: "s2", state: "down" },
        { op: "mark", id: "s3", state: "down" },
        { op: "set", id: "s2", lines: [] },
      ] },
    { say: "`S1`, `S4` and `S5` are a majority. They elect `S1`.",
      do: [{ op: "set", id: "s1", lines: ["leader"] }] },
    { say: "(iii) The new leader commits `x`, `y` and `z` at indexes 1, 2 and 3.",
      do: [
        { op: "slots", id: "s1", cells: xyz },
        { op: "slots", id: "s4", cells: xyz },
        { op: "slots", id: "s5", cells: xyz },
      ] },
    { say: "(iv) `S2` and `S3` recover and follow the log of the leader. Entries 1, 2 and 3 are gone from all nodes, and the loss is silent.",
      do: [
        { op: "mark", id: "s2", state: "wrong" },
        { op: "mark", id: "s3", state: "wrong" },
        { op: "slots", id: "s2", cells: xyz },
        { op: "slots", id: "s3", cells: xyz },
      ] },
  ],
};
export default scene;
