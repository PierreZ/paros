// Section 3.4.2 before "Waiting", Figure 4 (c)(i) and (c)(ii).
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
  title: "The leader discards the faulty entry",
  grid: [4, 2],
  actors: [
    { id: "s1", kind: "server", label: "S1", at: [1, 0] },
    { id: "s2", kind: "server", label: "S2", at: [0, 1] },
    { id: "s3", kind: "server", label: "S3", at: [1, 1] },
    { id: "s4", kind: "server", label: "S4", at: [2, 1] },
    { id: "s5", kind: "server", label: "S5", at: [3, 1] },
  ],
  steps: [
    { say: "Figure 4 (c)(i): entry 3 of the leader `S1` is faulty, and no other node has a copy. If `S1` waited for one, the system would be unavailable with no end.",
      do: [
        ...logs("a b !c", "a b -", "a b -", "a b -", "a b -"),
        set("s1", "leader"),
      ] },
    { say: "`S1` queries the followers for ⟨epoch 1, index 3⟩.",
      do: [msg("s1", ["s2", "s3", "s4", "s5"], "query ⟨1, 3⟩")] },
    { say: "Each follower answers that it does not have the entry. This is a negative acknowledgment.",
      do: [
        msg("s2", "s1", "dontHave"),
        msg("s3", "s1", "dontHave"),
        msg("s4", "s1", "dontHave"),
        msg("s5", "s1", "dontHave"),
        set("s1", "leader", "dontHave", "4 of 5"),
      ] },
    { say: "A majority does not have it, so it is not committed. `S1` discards it and continues.",
      do: [
        slots("s1", "a b -"),
        set("s1", "leader", "normal"),
      ] },
    { say: "Figure 4 (c)(ii): the entry is partly replicated. `S2` has a copy, but two of five copies are no majority, and the entry is not committed.",
      do: [
        ...logs("a b !c", "a b ~c", "a b -", "a b -", "a b -"),
        set("s1", "leader"),
      ] },
    { say: "`S1` queries the followers again.",
      do: [msg("s1", ["s2", "s3", "s4", "s5"], "query ⟨1, 3⟩")] },
    { say: "In this run the answers of `S3`, `S4` and `S5` arrive first. They are a majority of the followers.",
      do: [
        msg("s3", "s1", "dontHave"),
        msg("s4", "s1", "dontHave"),
        msg("s5", "s1", "dontHave"),
        set("s1", "leader", "dontHave", "3 of 5"),
      ] },
    { say: "`S1` discards the entry and does not wait for `S2`. It could recover the copy of `S2`, but safety does not need it.",
      do: [
        slots("s1", "a b -"),
        set("s1", "leader", "normal"),
      ] },
  ],
};
export default scene;
