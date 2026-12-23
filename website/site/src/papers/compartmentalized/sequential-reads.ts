// Section 3.6, "Sequentially Consistent Reads". The register and the late
// replicas are our example. The leader, the proxy leaders and the acceptors
// are one box, because no read asks them.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "Each client carries its own watermark",
  grid: [3, 3],
  actors: [
    { id: "c1", kind: "client", label: "c1", at: [0, 0] },
    { id: "wp", kind: "leader", label: "write path", at: [2, 0] },
    { id: "r1", kind: "replica", label: "r1", at: [0, 1] },
    { id: "r2", kind: "replica", label: "r2", at: [1, 1] },
    { id: "r3", kind: "replica", label: "r3", at: [2, 1] },
    { id: "c2", kind: "client", label: "c2", at: [1, 2] },
  ],
  steps: [
    { say: "Our example: a register is 0 up to entry 1, and `r3` is one entry late. No client has written or read, so each watermark `w` is −1.",
      do: [
        { op: "set", id: "c1", lines: ["w = −1"] },
        { op: "set", id: "c2", lines: ["w = −1"] },
        { op: "set", id: "r1", lines: ["value 0", "up to entry 1"] },
        { op: "set", id: "r2", lines: ["value 0", "up to entry 1"] },
        { op: "set", id: "r3", lines: ["value 0", "up to entry 0"] },
      ] },
    { say: "Client `c1` writes 5. The write goes through the leader, a proxy leader and the acceptors, as before.",
      do: [
        { op: "msg", from: "c1", to: "wp", label: "write 5" },
      ] },
    { say: "The write is chosen in entry 2, and `r1` executes it first.",
      do: [
        { op: "msg", from: "wp", to: "r1", label: "chosen⟨2, write 5⟩" },
        { op: "set", id: "r1", lines: ["value 5", "up to entry 2"] },
      ] },
    { say: "Replica `r1` sends the result and the log entry `j`. Client `c1` sets its watermark to `max(−1, 2) = 2`.",
      do: [
        { op: "msg", from: "r1", to: "c1", label: "OK, j = 2" },
        { op: "set", id: "c1", lines: ["w = 2"] },
      ] },
    { say: "Client `c1` reads at `r2`, and it sends its watermark.",
      do: [
        { op: "msg", from: "c1", to: "r2", label: "Read⟨r, 2⟩" },
      ] },
    { say: "Replica `r2` executed only up to entry 1, so it waits.",
      do: [
        { op: "set", id: "r2", lines: ["value 0", "up to entry 1", "r waits for 2"] },
      ] },
    { say: "Entry 2 arrives, and `r2` executes it.",
      do: [
        { op: "msg", from: "wp", to: "r2", label: "chosen⟨2, write 5⟩" },
        { op: "set", id: "r2", lines: ["value 5", "up to entry 2"] },
      ] },
    { say: "Then `r2` executes the read. Client `c1` sees its own write.",
      do: [
        { op: "msg", from: "r2", to: "c1", label: "5, j = 2" },
        { op: "set", id: "c1", lines: ["w = 2", "read 5"] },
      ] },
    { say: "Client `c2` has seen nothing yet. It reads at `r3` with its watermark −1.",
      do: [
        { op: "msg", from: "c2", to: "r3", label: "Read⟨r, −1⟩" },
      ] },
    { say: "Replica `r3` does not have to wait, so it answers immediately. The value is old.",
      do: [
        { op: "msg", from: "r3", to: "c2", label: "0, j = 0" },
        { op: "set", id: "c2", lines: ["w = 0", "read 0"] },
      ] },
    { say: "The write of 5 ended before this read began. A linearizable read cannot return 0 here, but a sequentially consistent read can.",
      do: [
        { op: "set", id: "c2", lines: ["w = 0", "read 0: old"] },
      ] },
    { say: "Then client `c2` reads at `r1`, with its new watermark 0.",
      do: [
        { op: "msg", from: "c2", to: "r1", label: "Read⟨r, 0⟩" },
      ] },
    { say: "It gets the new value, and its watermark is now 2.",
      do: [
        { op: "msg", from: "r1", to: "c2", label: "5, j = 2" },
        { op: "set", id: "c2", lines: ["w = 2", "read 5"] },
      ] },
    { say: "Client `c2` cannot go back in the log. If it asks `r3` again, `r3` must wait for entry 2.",
      do: [
        { op: "msg", from: "c2", to: "r3", label: "Read⟨r, 2⟩" },
        { op: "set", id: "r3", lines: ["value 0", "up to entry 0", "r waits for 2"] },
      ] },
  ],
};
export default scene;
