// Section 8.6: four messages for each write at a chain node, two at a replica.
// The paper gives the counts; which messages they are is our reading.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "Four messages against two",
  grid: [3, 3],
  actors: [
    { id: "n2", kind: "log", label: "n2", at: [0, 0] },
    { id: "n3", kind: "log", label: "n3", at: [1, 0] },
    { id: "n4", kind: "log", label: "n4", at: [2, 0] },
    { id: "l1", kind: "proxy-leader", label: "l1", at: [0, 1] },
    { id: "r1", kind: "replica", label: "r1", at: [1, 2] },
    { id: "c1", kind: "client", label: "c1", at: [2, 1] },
  ],
  groups: [
    { id: "CR", title: "CRAQ", members: ["n2", "n3", "n4"] },
    { id: "CM", title: "Compartmentalized MultiPaxos", members: ["l1", "r1", "c1"] },
  ],
  steps: [
    { say: "The paper counts four messages for each write at a chain node, and two at a replica (section 8.6). It does not list them: this list is our reading.",
      do: [{ op: "set", id: "n3", lines: ["0 msgs"] }, { op: "set", id: "r1", lines: ["0 msgs"] }] },
    { say: "Look at the chain node `n3`. The write comes from the node before.",
      do: [{ op: "msg", from: "n2", to: "n3", label: "write" }, { op: "set", id: "n3", lines: ["1 msg"] }] },
    { say: "`n3` sends the write to the next node.",
      do: [{ op: "msg", from: "n3", to: "n4", label: "write" }, { op: "set", id: "n3", lines: ["2 msgs"] }] },
    { say: "Later, the acknowledgement comes back.",
      do: [{ op: "msg", from: "n4", to: "n3", label: "ack" }, { op: "set", id: "n3", lines: ["3 msgs"] }] },
    { say: "`n3` sends the acknowledgement on: four messages.",
      do: [{ op: "msg", from: "n3", to: "n2", label: "ack" }, { op: "set", id: "n3", lines: ["4 msgs"] }] },
    { say: "Now look at the replica `r1`. A chosen command comes from a proxy leader.",
      do: [{ op: "msg", from: "l1", to: "r1", label: "chosen⟨i, x⟩" }, { op: "set", id: "r1", lines: ["1 msg"] }] },
    { say: "`r1` executes it and sends the result: two messages. Even with no skew, CRAQ does more work for each write.",
      do: [{ op: "msg", from: "r1", to: "c1", label: "result" }, { op: "set", id: "r1", lines: ["2 msgs"] }] },
  ],
};
export default scene;
