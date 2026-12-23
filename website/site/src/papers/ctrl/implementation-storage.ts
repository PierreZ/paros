// Section 4.1, the first paragraph: the log file and the rule for a batch.
import type { Scene } from "../../papers";

const ok = (l: string) => ({ label: l, state: "chosen" as const });
const bad = (l: string) => ({ label: l, state: "faulty" as const });
const zero = { label: "0", state: "empty" as const };

const scene: Scene = {
  title: "One log file, and a batch that a crash cut",
  grid: [1, 2],
  marks: { chosen: "correct" },
  actors: [
    { id: "h", kind: "log", label: "header: identifiers", at: [0, 0] },
    { id: "e", kind: "log", label: "log entries", at: [0, 1] },
  ],
  groups: [{ id: "f", title: "one log file", members: ["h", "e"] }],
  steps: [
    { say: "Our example of section 4.1. A log file has a fixed size, and it is preallocated with zeros.",
      do: [
        { op: "slots", id: "h", cells: [zero, zero, zero, zero, zero] },
        { op: "slots", id: "e", cells: [zero, zero, zero, zero, zero] },
      ] },
    { say: "The node writes entries 1 and 2 in one batch. The identifiers go in the reserved header, at least a few megabytes from the entries.",
      do: [
        { op: "slots", id: "h", cells: [ok("id 1"), ok("id 2"), zero, zero, zero] },
        { op: "slots", id: "e", cells: [ok("1"), ok("2"), zero, zero, zero] },
      ] },
    { say: "The node starts a second batch, entries 3 to 5, and crashes. Entry 4 is torn, and its identifier did not reach the disk.",
      do: [
        { op: "slots", id: "h", cells: [ok("id 1"), ok("id 2"), ok("id 3"), zero, ok("id 5")] },
        { op: "slots", id: "e", cells: [ok("1"), ok("2"), ok("3"), bad("4"), ok("5")] },
      ] },
    { say: "Also, a disk fault corrupts entry 2. Its identifier is far away and is not damaged.",
      do: [{ op: "slots", id: "e", cells: [ok("1"), bad("2"), ok("3"), bad("4"), ok("5")] }] },
    { say: "At boot, CLSTORE finds the first faulty entry without an identifier: entry 4. It discards entry 4 and the entries after it.",
      do: [
        { op: "slots", id: "h", cells: [ok("id 1"), ok("id 2"), ok("id 3"), zero, zero] },
        { op: "slots", id: "e", cells: [ok("1"), bad("2"), ok("3"), zero, zero] },
      ] },
    { say: "Entry 2 is a faulty entry before that point. CLSTORE marks it as corrupted and gives its identifier to the distributed layer.",
      do: [{ op: "set", id: "e", lines: ["entry 2: corrupted"] }] },
  ],
};
export default scene;
