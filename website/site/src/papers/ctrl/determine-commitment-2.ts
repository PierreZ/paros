// Section 3.4.2, the converse: our example of a committed entry and a majority that answers.
import type { Scene } from "../../papers";

// "a": a committed entry, "~a": not known committed, "!a": faulty, "-": no entry.
const log = (t: string) => t.split(" ").map((x) =>
  x === "-" ? { label: "", state: "empty" as const }
  : x[0] === "!" ? { label: x.slice(1), state: "faulty" as const }
  : x[0] === "~" ? { label: x.slice(1) }
  : { label: x, state: "chosen" as const });
const slots = (id: string, t: string) => ({ op: "slots" as const, id, cells: log(t) });
const logs = (...t: string[]) => t.map((x, k) => slots(`s${k + 1}`, x));
const set = (id: string, ...lines: string[]) => ({ op: "set" as const, id, lines });

const scene: Scene = {
  title: "A committed entry is always found",
  grid: [1, 5],
  actors: [
    { id: "s1", kind: "server", label: "S1", at: [0, 0] },
    { id: "s2", kind: "server", label: "S2", at: [0, 1] },
    { id: "s3", kind: "server", label: "S3", at: [0, 2] },
    { id: "s4", kind: "server", label: "S4", at: [0, 3] },
    { id: "s5", kind: "server", label: "S5", at: [0, 4] },
  ],
  steps: [
    { say: "Our example: entry 3 is committed, so a majority has it. It is on `S1`, `S2` and `S3`, and the copy of the leader `S1` is faulty.",
      do: [
        ...logs("a b !c", "a b c", "a b c", "a b -", "a b -"),
        set("s1", "leader"),
        { op: "lit", set: "c", ids: ["s1", "s2", "s3"], title: "has entry 3" },
      ] },
    { say: "The worst three answers for the leader come from `S3`, `S4` and `S5`. Even this majority contains a node with the entry.",
      do: [
        { op: "lit", set: "q", ids: ["s3", "s4", "s5"], title: "answers the query" },
        set("s4", "dontHave"),
        set("s5", "dontHave"),
        set("s3", "have: c"),
      ] },
    { say: "Only two nodes can answer `dontHave`, so the leader never discards this entry. It repairs its copy with the answer of `S3`.",
      do: [slots("s1", "a b c")] },
  ],
};
export default scene;
