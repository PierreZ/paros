// Section 3.4.3, last paragraph: our example, with one fault of each kind on the leader.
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
  title: "A leader that fails in the middle, in two runs",
  grid: [4, 2],
  marks: { down: "crashed or partitioned" },
  actors: [
    { id: "s1", kind: "server", label: "S1", at: [1, 0] },
    { id: "s2", kind: "server", label: "S2", at: [0, 1] },
    { id: "s3", kind: "server", label: "S3", at: [1, 1] },
    { id: "s4", kind: "server", label: "S4", at: [2, 1] },
    { id: "s5", kind: "server", label: "S5", at: [3, 1] },
  ],
  steps: [
    { say: "Our example for section 3.4.3: the leader `S1` has two faulty entries. Entry 1 is committed, and entry 3 is not.",
      do: [
        ...logs("!a b !c", "a b -", "a b -", "a b -", "a b -"),
        set("s1", "leader"),
      ] },
    { say: "Run 1: `S1` starts with entry 1.",
      do: [msg("s1", ["s2", "s3", "s4", "s5"], "query ⟨1, 1⟩")] },
    { say: "A follower has the entry, and `S1` repairs it.",
      do: [
        msg("s2", "s1", "have: a"),
        slots("s1", "a b !c"),
      ] },
    { say: "Now `S1` crashes or is partitioned. Entry 1 is a repaired committed entry, which is safe.",
      do: [
        mark("s1", "down"),
        set("s1"),
      ] },
    { say: "The followers elect a new leader, and the system makes progress with `d²` in epoch 2.",
      do: [
        set("s2", "leader"),
        msg("s2", ["s3", "s4", "s5"], "⟨2, 3⟩ = d"),
        slots("s2", "a b d²"),
        slots("s3", "a b d²"),
        slots("s4", "a b d²"),
        slots("s5", "a b d²"),
      ] },
    { say: "Run 2: the same start, but `S1` starts with entry 3.",
      do: [
        ...logs("!a b !c", "a b -", "a b -", "a b -", "a b -"),
        mark("s1", "idle"),
        set("s1", "leader"),
        set("s2"),
      ] },
    { say: "It queries the followers for ⟨epoch 1, index 3⟩.",
      do: [msg("s1", ["s2", "s3", "s4", "s5"], "query ⟨1, 3⟩")] },
    { say: "A majority does not have the entry, and `S1` discards it.",
      do: [
        msg("s2", "s1", "dontHave"),
        msg("s3", "s1", "dontHave"),
        msg("s4", "s1", "dontHave"),
        slots("s1", "!a b -"),
      ] },
    { say: "Now `S1` crashes or is partitioned. It lost only an entry that was not committed, which is safe too.",
      do: [
        mark("s1", "down"),
        set("s1"),
      ] },
    { say: "The followers elect a new leader and make progress.",
      do: [
        set("s2", "leader"),
        msg("s2", ["s3", "s4", "s5"], "⟨2, 3⟩ = d"),
        slots("s2", "a b d²"),
        slots("s3", "a b d²"),
        slots("s4", "a b d²"),
        slots("s5", "a b d²"),
      ] },
    { say: "When `S1` comes back, it is a follower with a faulty entry. It informs the new leader.",
      do: [
        mark("s1", "idle"),
        msg("s1", "s2", "faulty ⟨1, 1⟩"),
      ] },
    { say: "The new leader has the entry and supplies it, with the entry of index 3.",
      do: [
        msg("s2", "s1", "a, d²"),
        slots("s1", "a b d²"),
      ] },
  ],
};
export default scene;
