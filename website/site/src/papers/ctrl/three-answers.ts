// Section 3.4.3: the three responses, on the logs of Figure 4 (d)(iii) with all nodes up.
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
  title: "One query, three kinds of answers",
  grid: [4, 2],
  actors: [
    { id: "s1", kind: "server", label: "S1", at: [1, 0] },
    { id: "s2", kind: "server", label: "S2", at: [0, 1] },
    { id: "s3", kind: "server", label: "S3", at: [1, 1] },
    { id: "s4", kind: "server", label: "S4", at: [2, 1] },
    { id: "s5", kind: "server", label: "S5", at: [3, 1] },
  ],
  steps: [
    { say: "Section 3.4.3, on the logs of Figure 4 (d)(iii), but with all nodes up. Entry 3 of the leader `S1` is faulty.",
      do: [
        ...logs("a b !c", "a b -", "a b -", "a b !c", "a b ~c"),
        set("s1", "leader"),
      ] },
    { say: "The leader queries the followers for the entry ⟨epoch 1, index 3⟩.",
      do: [msg("s1", ["s2", "s3", "s4", "s5"], "query ⟨1, 3⟩")] },
    { say: "`haveFaulty`: the follower has the entry, but it is faulty in its log too. This is Case 3, and the leader waits for Case 1 or Case 2.",
      do: [
        msg("s4", "s1", "haveFaulty"),
        set("s1", "leader", "waits"),
      ] },
    { say: "`dontHave`: the follower does not have the entry in its log. Two of these answers are no majority.",
      do: [
        msg("s2", "s1", "dontHave"),
        msg("s3", "s1", "dontHave"),
        set("s1", "leader", "dontHave", "2 of 5"),
      ] },
    { say: "`have`: the follower has the entry, and it is not faulty. This is Case 1: the leader repairs its log and proceeds to normal operation.",
      do: [
        msg("s5", "s1", "have: c"),
        slots("s1", "a b ~c"),
        set("s1", "leader", "normal"),
      ] },
  ],
};
export default scene;
