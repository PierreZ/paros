// Section 3.4.2, "Waiting to Determine Commitment", Figure 4 (d)(i) and (d)(ii).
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
  title: "Two answers are not sufficient",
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
    { say: "Figure 4 (d)(i): entry 3 of the leader `S1` is faulty. `S4` and `S5` have it, but they are down or very slow, so the leader does not know this.",
      do: [
        ...logs("a b !c", "a b -", "a b -", "a b ~c", "a b ~c"),
        set("s1", "leader"),
        mark("s4", "down"),
        mark("s5", "down"),
      ] },
    { say: "`S1` queries the followers for ⟨epoch 1, index 3⟩. `S4` and `S5` do not answer.",
      do: [
        msg("s1", ["s2", "s3"], "query ⟨1, 3⟩"),
        msg("s1", ["s4", "s5"], "query ⟨1, 3⟩", true),
      ] },
    { say: "`S2` and `S3` do not have the entry. These are two negative acknowledgments, and a majority of five is three.",
      do: [
        msg("s2", "s1", "dontHave"),
        msg("s3", "s1", "dontHave"),
        set("s1", "leader", "dontHave", "2 of 5"),
      ] },
    { say: "The leader must wait for `S4` or `S5`. To discard the entry now could violate safety.",
      do: [set("s1", "leader", "dontHave", "2 of 5", "waits")] },
    { say: "`S4` is reachable again and gets the query.",
      do: [
        mark("s4", "idle"),
        msg("s1", "s4", "query ⟨1, 3⟩"),
      ] },
    { say: "`S4` answers with the correct entry. The leader decides immediately: it repairs its log and continues.",
      do: [
        msg("s4", "s1", "have: c"),
        slots("s1", "a b ~c"),
        set("s1", "leader", "normal"),
      ] },
    { say: "Figure 4 (d)(ii): the same start, but `S4` and `S5` do not have entry 3. The leader cannot see the difference.",
      do: [
        ...logs("a b !c", "a b -", "a b -", "a b -", "a b -"),
        set("s1", "leader"),
        mark("s4", "down"),
      ] },
    { say: "`S1` queries the followers for ⟨epoch 1, index 3⟩. `S4` and `S5` do not answer.",
      do: [
        msg("s1", ["s2", "s3"], "query ⟨1, 3⟩"),
        msg("s1", ["s4", "s5"], "query ⟨1, 3⟩", true),
      ] },
    { say: "Again there are two negative acknowledgments, and the leader waits.",
      do: [
        msg("s2", "s1", "dontHave"),
        msg("s3", "s1", "dontHave"),
        set("s1", "leader", "dontHave", "2 of 5"),
      ] },
    { say: "`S4` is reachable again and gets the query.",
      do: [
        mark("s4", "idle"),
        msg("s1", "s4", "query ⟨1, 3⟩"),
      ] },
    { say: "`S4` does not have the entry. Three negative acknowledgments are a majority of five.",
      do: [
        msg("s4", "s1", "dontHave"),
        set("s1", "leader", "dontHave", "3 of 5"),
      ] },
    { say: "The entry is not committed. The leader discards it and continues to normal operation.",
      do: [
        slots("s1", "a b -"),
        set("s1", "leader", "normal"),
      ] },
  ],
};
export default scene;
