// Section 3.4, last paragraph before 3.4.1, Figure 4 (b)(i) and (b)(ii), with the restriction.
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
const mark = (id: string, state: "idle" | "down" | "wrong") => ({ op: "mark" as const, id, state });

const scene: Scene = {
  title: "No node can be the leader",
  grid: [1, 5],
  marks: { down: "down or very slow" },
  actors: [
    { id: "s1", kind: "server", label: "S1", at: [0, 0] },
    { id: "s2", kind: "server", label: "S2", at: [0, 1] },
    { id: "s3", kind: "server", label: "S3", at: [0, 2] },
    { id: "s4", kind: "server", label: "S4", at: [0, 3] },
    { id: "s5", kind: "server", label: "S5", at: [0, 4] },
  ],
  steps: [
    { say: "The nodes of Figure 4 (b)(i), before the fault: `S4` and `S5` are down or very slow. Three of five nodes are up, which is a majority.",
      do: [
        ...logs("a b c", "a b -", "a b -", "a b c", "a b c"),
        mark("s4", "down"),
        mark("s5", "down"),
      ] },
    { say: "One storage fault occurs: entry 1 of `S1` is faulty. This is the state of the figure.",
      do: [slots("s1", "!a b c")] },
    { say: "The restriction excludes `S1`. `S2` and `S3` are lagging, so the protocol excludes them.",
      do: [
        set("s1", "faulty: excluded"),
        set("s2", "lagging: excluded"),
        set("s3", "lagging: excluded"),
      ] },
    { say: "No node can be the leader, and the system is unavailable. But the nodes that are up have a correct copy of each entry: `a` on `S2` and `S3`, `b` on all three, and `c` on `S1`." },
    { say: "Figure 4 (b)(ii): all five nodes are up. Three entries are faulty, on three nodes.",
      do: [
        ...logs("!a b c", "a b -", "a b -", "!a b c", "a !b c"),
        mark("s4", "idle"),
        mark("s5", "idle"),
        set("s1"),
        set("s2"),
        set("s3"),
      ] },
    { say: "The restriction excludes `S1`, `S4` and `S5`. `S2` and `S3` are lagging.",
      do: [
        set("s1", "faulty: excluded"),
        set("s4", "faulty: excluded"),
        set("s5", "faulty: excluded"),
        set("s2", "lagging: excluded"),
        set("s3", "lagging: excluded"),
      ] },
    { say: "Again no node can be the leader. No single log is complete and correct, but each entry has a correct copy on some node." },
  ],
};
export default scene;
