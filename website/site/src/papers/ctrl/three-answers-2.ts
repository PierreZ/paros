// Section 3.4.3: Case 1 and Case 2 in any order, on the logs of Figure 4 (c)(ii).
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
const msg = (from: string, to: string | string[], label: string, lost = false) => ({ op: "msg" as const, from, to, label, lost });

const scene: Scene = {
  title: "The first case wins",
  grid: [4, 2],
  actors: [
    { id: "s1", kind: "server", label: "S1", at: [1, 0] },
    { id: "s2", kind: "server", label: "S2", at: [0, 1] },
    { id: "s3", kind: "server", label: "S3", at: [1, 1] },
    { id: "s4", kind: "server", label: "S4", at: [2, 1] },
    { id: "s5", kind: "server", label: "S5", at: [3, 1] },
  ],
  steps: [
    { say: "The logs of Figure 4 (c)(ii): both cases are possible. `S2` has a correct copy, and three followers do not have the entry.",
      do: [
        ...logs("a b !c", "a b ~c", "a b -", "a b -", "a b -"),
        set("s1", "leader"),
      ] },
    { say: "The leader queries the followers.",
      do: [msg("s1", ["s2", "s3", "s4", "s5"], "query ⟨1, 3⟩")] },
    { say: "Order 1: the answer of `S2` arrives first. This is Case 1.",
      do: [
        msg("s2", "s1", "have: c"),
        slots("s1", "a b ~c"),
        set("s1", "leader", "Case 1"),
      ] },
    { say: "The leader keeps the entry and replicates it. The entry was not committed, but a correct entry does no harm.",
      do: [
        msg("s1", ["s3", "s4", "s5"], "⟨1, 3⟩ = c"),
        ...logs("a b c", "a b c", "a b c", "a b c", "a b c"),
      ] },
    { say: "Order 2: the same start. This time the three `dontHave` answers arrive first.",
      do: [
        ...logs("a b !c", "a b ~c", "a b -", "a b -", "a b -"),
        set("s1", "leader"),
      ] },
    { say: "This is Case 2. The leader discards the entry, which is safe because the entry was not committed.",
      do: [
        msg("s3", "s1", "dontHave"),
        msg("s4", "s1", "dontHave"),
        msg("s5", "s1", "dontHave"),
        slots("s1", "a b -"),
        set("s1", "leader", "Case 2"),
      ] },
  ],
};
export default scene;
