// Section 3.4.1, Figure 4 (b)(i) and (b)(ii).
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
const msg = (from: string, to: string | string[], label: string, lost = false) => ({ op: "msg" as const, from, to, label, lost });

const scene: Scene = {
  title: "The leader repairs its own log",
  grid: [4, 2],
  marks: { down: "down or very slow" },
  actors: [
    { id: "s1", kind: "server", label: "S1", at: [1, 0] },
    { id: "s2", kind: "server", label: "S2", at: [0, 1] },
    { id: "s3", kind: "server", label: "S3", at: [1, 1] },
    { id: "s4", kind: "server", label: "S4", at: [2, 1] },
    { id: "s5", kind: "server", label: "S5", at: [3, 1] },
  ],
  steps: [
    { say: "Figure 4 (b)(i): the restriction is gone, and `S1` is the leader. Its log is the most up-to-date of the nodes that are up, but its entry 1 is faulty.",
      do: [
        ...logs("!a b c", "a b -", "a b -", "a b c", "a b c"),
        set("s1", "leader"),
        mark("s4", "down"),
        mark("s5", "down"),
      ] },
    { say: "`S1` accepts no new command yet. It asks its followers for ⟨epoch 1, index 1⟩.",
      do: [
        msg("s1", ["s2", "s3"], "query ⟨1, 1⟩"),
        msg("s1", ["s4", "s5"], "query ⟨1, 1⟩", true),
      ] },
    { say: "`S2` and `S3` have correct copies. They send the entry, and `S1` repairs its log.",
      do: [
        msg("s2", "s1", "have: a"),
        msg("s3", "s1", "have: a"),
        slots("s1", "a b c"),
      ] },
    { say: "The log of `S1` is complete and correct. It proceeds to normal operation.",
      do: [set("s1", "leader", "normal")] },
    { say: "Figure 4 (b)(ii): entry 1 is faulty on `S1` and on `S4`, and entry 2 on `S5`. All nodes are up.",
      do: [
        ...logs("!a b c", "a b -", "a b -", "!a b c", "a !b c"),
        mark("s4", "idle"),
        mark("s5", "idle"),
        set("s1", "leader"),
      ] },
    { say: "`S1` sends the same query to all followers.",
      do: [msg("s1", ["s2", "s3", "s4", "s5"], "query ⟨1, 1⟩")] },
    { say: "`S2`, `S3` and `S5` have a correct copy of entry 1. The copy of `S4` is faulty too, but one correct copy is sufficient.",
      do: [
        msg("s2", "s1", "have: a"),
        msg("s3", "s1", "have: a"),
        msg("s4", "s1", "haveFaulty"),
        msg("s5", "s1", "have: a"),
        slots("s1", "a b c"),
      ] },
    { say: "`S1` proceeds to normal operation. Now it can repair the entries of `S4` and `S5`, as an intact leader does.",
      do: [set("s1", "leader", "normal")] },
  ],
};
export default scene;
