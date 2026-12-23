// Section 3.4, "Naive Approach: Leader Restriction", Figure 4 (a)(i) and (a)(ii).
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

const scene: Scene = {
  title: "A leader without a faulty entry",
  grid: [1, 5],
  actors: [
    { id: "s1", kind: "server", label: "S1", at: [0, 0] },
    { id: "s2", kind: "server", label: "S2", at: [0, 1] },
    { id: "s3", kind: "server", label: "S3", at: [0, 2] },
    { id: "s4", kind: "server", label: "S4", at: [0, 3] },
    { id: "s5", kind: "server", label: "S5", at: [0, 4] },
  ],
  steps: [
    { say: "Figure 4 (a)(i): five logs with the indexes 1 to 3. Entry 1 of `S4` and entry 2 of `S5` are faulty, and `S2` and `S3` have no entry 3.",
      do: [...logs("a b c", "a b -", "a b -", "!a b c", "a !b c")] },
    { say: "On `S4` and on `S5`, the local storage layer detects the fault. It passes the identifier ⟨epoch, index⟩ to the distributed layer.",
      do: [
        set("s4", "faulty ⟨1, 1⟩"),
        set("s5", "faulty ⟨1, 2⟩"),
      ] },
    { say: "The naive rule is: a node with a faulty entry cannot be elected. It excludes `S4` and `S5`.",
      do: [
        set("s4", "faulty: excluded"),
        set("s5", "faulty: excluded"),
      ] },
    { say: "The protocol already refuses a leader with an incomplete log. This excludes `S2` and `S3`, which are lagging.",
      do: [
        set("s2", "lagging: excluded"),
        set("s3", "lagging: excluded"),
      ] },
    { say: "Only `S1` can become the leader. It has all committed entries, and none of them is faulty.",
      do: [set("s1", "leader")] },
    { say: "Figure 4 (a)(ii): the entry `c³` is from epoch 3, and four nodes have it. `S5` has a faulty entry of epoch 2 at index 3, and the figure does not show its data.",
      do: [
        ...logs("a b c³", "a b c³", "a b c³", "a b c³", "a b !?²"),
        set("s1"),
        set("s2"),
        set("s3"),
        set("s4"),
        set("s5", "faulty ⟨2, 3⟩"),
      ] },
    { say: "The rule excludes only `S5` here. The paper assumes that `S1` is the leader again.",
      do: [
        set("s5", "faulty: excluded"),
        set("s1", "leader"),
      ] },
  ],
};
export default scene;
