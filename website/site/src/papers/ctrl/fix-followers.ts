// Section 3.4, "Fixing Followers' Logs", Figure 4 (a)(i).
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
  title: "The leader has the entry",
  grid: [4, 2],
  actors: [
    { id: "s1", kind: "server", label: "S1", at: [1, 0] },
    { id: "s2", kind: "server", label: "S2", at: [0, 1] },
    { id: "s3", kind: "server", label: "S3", at: [1, 1] },
    { id: "s4", kind: "server", label: "S4", at: [2, 1] },
    { id: "s5", kind: "server", label: "S5", at: [3, 1] },
  ],
  steps: [
    { say: "Figure 4 (a)(i): `S1` is the leader and has no faulty entry. Entry 1 of `S4` and entry 2 of `S5` are faulty.",
      do: [
        ...logs("a b c", "a b -", "a b -", "!a b c", "a !b c"),
        set("s1", "leader"),
      ] },
    { say: "The followers inform the leader of their faulty entries. Each identifier is a pair ⟨epoch, index⟩.",
      do: [
        msg("s4", "s1", "faulty ⟨1, 1⟩"),
        msg("s5", "s1", "faulty ⟨1, 2⟩"),
      ] },
    { say: "`S1` has both entries. It supplies the correct ones, and the two logs are repaired.",
      do: [
        msg("s1", "s4", "⟨1, 1⟩ = a"),
        msg("s1", "s5", "⟨1, 2⟩ = b"),
        slots("s4", "a b c"),
        slots("s5", "a b c"),
      ] },
  ],
};
export default scene;
