// Section 5, first part: proposers and replicas (f = 1, an example of ours).
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "A proposer joins, and a replica leaves",
  grid: [3, 3],
  actors: [
    { id: "p1", kind: "proposer", label: "p1", at: [0, 0] },
    { id: "p2", kind: "proposer", label: "p2", at: [1, 0] },
    { id: "p3", kind: "proposer", label: "p3", at: [2, 0], hidden: true },
    { id: "r1", kind: "replica", label: "r1", at: [0, 1] },
    { id: "r2", kind: "replica", label: "r2", at: [1, 1] },
    { id: "r3", kind: "replica", label: "r3", at: [2, 1] },
    { id: "r4", kind: "replica", label: "r4", at: [1, 2], hidden: true },
  ],
  steps: [
    { say: "Our example has `f = 1`, so each chosen command must stay on `f+1 = 2` replicas. The command `c` is on `r1` and `r2` only.",
      do: [
        { op: "set", id: "r1", lines: ["a b c"] },
        { op: "set", id: "r2", lines: ["a b c"] },
        { op: "set", id: "r3", lines: ["a b"] },
      ] },
    { say: "A new proposer `p3` joins. This is safe at any time.",
      do: [{ op: "show", id: "p3" }, { op: "mark", id: "p3", state: "new" }] },
    { say: "It learns the chosen commands from a replica. This is for speed, not for safety.",
      do: [{ op: "msg", from: "p3", to: "r2", label: "what is chosen?" }] },
    { do: [
        { op: "msg", from: "r2", to: "p3", label: "a b c" },
        { op: "set", id: "p3", lines: ["a b c"] },
      ] },
    { say: "A proposer can also leave at any time.",
      do: [{ op: "mark", id: "p2", state: "retired" }] },
    { say: "The replica `r1` must leave too. But then `c` would be on one replica only, so `r1` stays for now.",
      do: [{ op: "set", id: "r1", lines: ["a b c", "must stay"] }] },
    { say: "A new replica `r4` copies the log from an existing replica first.",
      do: [{ op: "show", id: "r4" }, { op: "mark", id: "r4", state: "new" }] },
    { do: [{ op: "msg", from: "r4", to: "r2", label: "the log?" }] },
    { do: [
        { op: "msg", from: "r2", to: "r4", label: "a b c" },
        { op: "set", id: "r4", lines: ["a b c"] },
        { op: "mark", id: "r4", state: "idle" },
      ] },
    { say: "Without `r1`, each command is still on two replicas or more. Now `r1` can leave.",
      do: [{ op: "set", id: "r1", lines: ["a b c"] }, { op: "mark", id: "r1", state: "retired" }] },
  ],
};
export default scene;
