// Section 3.4, "Fixing Followers' Logs", Figure 4 (a)(ii), with the history that the paper gives as possible.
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
  title: "The leader does not have the entry",
  grid: [4, 2],
  marks: { down: "crashed" },
  actors: [
    { id: "s1", kind: "server", label: "S1", at: [1, 0] },
    { id: "s2", kind: "server", label: "S2", at: [0, 1] },
    { id: "s3", kind: "server", label: "S3", at: [1, 1] },
    { id: "s4", kind: "server", label: "S4", at: [2, 1] },
    { id: "s5", kind: "server", label: "S5", at: [3, 1] },
  ],
  steps: [
    { say: "How Figure 4 (a)(ii) is possible: `S5` is the leader of epoch 2. It appends an entry at index 3, and the figure does not show its data.",
      do: [
        ...logs("a b -", "a b -", "a b -", "a b -", "a b ~?²"),
        set("s5", "leader"),
      ] },
    { say: "`S5` crashes immediately. No other node has this entry.",
      do: [
        mark("s5", "down"),
        set("s5"),
      ] },
    { say: "The other nodes go on without `S5`. In epoch 3 they commit another entry at index 3.",
      do: [
        ...logs("a b c³", "a b c³", "a b c³", "a b c³"),
        set("s1", "leader"),
      ] },
    { say: "`S5` comes back, and its entry at index 3 is faulty. This is the state of Figure 4 (a)(ii).",
      do: [
        mark("s5", "idle"),
        slots("s5", "a b !?²"),
      ] },
    { say: "`S5` informs the leader that its entry ⟨epoch 2, index 3⟩ is faulty.",
      do: [msg("s5", "s1", "faulty ⟨2, 3⟩")] },
    { say: "`S1` has ⟨3, 3⟩, but it does not have ⟨2, 3⟩. The leader has all committed entries, so the entry of `S5` is not committed.",
      do: [set("s1", "leader", "no ⟨2, 3⟩")] },
    { say: "The leader instructs `S5` to truncate the faulty entry.",
      do: [
        msg("s1", "s5", "truncate ⟨2, 3⟩"),
        slots("s5", "a b -"),
      ] },
    { say: "The leader also replicates the correct entry of index 3.",
      do: [
        msg("s1", "s5", "⟨3, 3⟩ = c"),
        slots("s5", "a b c³"),
        set("s1", "leader"),
      ] },
  ],
};
export default scene;
