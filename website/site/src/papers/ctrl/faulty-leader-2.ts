// Section 3.4.1, second paragraph: our example of an application out of order.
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
  title: "A node that skips a faulty command",
  grid: [2, 1],
  marks: { wrong: "wrong state" },
  actors: [
    { id: "s1", kind: "server", label: "S1", at: [0, 0] },
    { id: "s2", kind: "server", label: "S2", at: [1, 0] },
  ],
  steps: [
    { say: "Our example for section 3.4.1: `a` writes x = 1 and `b` writes x = 2. Both are committed, and entry 1 of `S1` is faulty.",
      do: [
        ...logs("!a b", "a b"),
        set("s1", "x = 0"),
        set("s2", "x = 0"),
      ] },
    { say: "`S2` applies `a` and then `b`.",
      do: [
        { op: "slots", id: "s2", cells: [{ label: "a", state: "executed" }, { label: "b", state: "executed" }] },
        set("s2", "x = 2"),
      ] },
    { say: "`S1` skips the faulty command and applies `b`.",
      do: [
        { op: "slots", id: "s1", cells: [{ label: "a", state: "faulty" }, { label: "b", state: "executed" }] },
        set("s1", "x = 2"),
      ] },
    { say: "Later `S1` repairs entry 1 and applies `a`. The two state machines are different, and safety is lost.",
      do: [
        { op: "slots", id: "s1", cells: [{ label: "a", state: "executed" }, { label: "b", state: "executed" }] },
        set("s1", "x = 1"),
        mark("s1", "wrong"),
      ] },
  ],
};
export default scene;
