// Section 3.6, "Eventually Consistent Reads". The log is our example: entry k
// writes v = k + 1.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "A read that never waits",
  grid: [2, 3],
  actors: [
    { id: "wp", kind: "leader", label: "write path", at: [1, 0] },
    { id: "r1", kind: "replica", label: "r1", at: [0, 1] },
    { id: "r2", kind: "replica", label: "r2", at: [1, 1] },
    { id: "c1", kind: "client", label: "c1", at: [0, 2] },
  ],
  steps: [
    { say: "Entries 0 to 3 write `v = 1` to `v = 4` (our example). Replica `r1` executed them all, and `r2` executed only entries 0 and 1.",
      do: [
        { op: "slots", id: "r1", cells: [{ label: "0", state: "executed" }, { label: "1", state: "executed" }, { label: "2", state: "executed" }, { label: "3", state: "executed" }] },
        { op: "slots", id: "r2", cells: [{ label: "0", state: "executed" }, { label: "1", state: "executed" }, { label: "2", state: "hole" }, { label: "3", state: "pending" }] },
        { op: "set", id: "r1", lines: ["up to entry 3", "v = 4"] },
        { op: "set", id: "r2", lines: ["up to entry 1", "v = 2"] },
      ] },
    { say: "Client `c1` sends a read directly to `r1`. It asks no acceptor and sends no index.",
      do: [
        { op: "msg", from: "c1", to: "r1", label: "read r" },
      ] },
    { say: "Replica `r1` executes the read immediately and answers.",
      do: [
        { op: "msg", from: "r1", to: "c1", label: "4" },
        { op: "set", id: "c1", lines: ["read 4"] },
      ] },
    { say: "The same client reads again, now at `r2`.",
      do: [
        { op: "msg", from: "c1", to: "r2", label: "read r" },
      ] },
    { say: "Replica `r2` is late, but it does not wait. The client gets an older value.",
      do: [
        { op: "msg", from: "r2", to: "c1", label: "2" },
        { op: "set", id: "c1", lines: ["read 4, then 2"] },
      ] },
    { say: "Replica `r2` already has entry 3, but entry 2 is missing. So it did not execute entry 3.",
      do: [
        { op: "set", id: "r2", lines: ["up to entry 1", "v = 2", "entry 3 waits"] },
      ] },
    { say: "The read saw entries 0 and 1, and no more. This is a prefix of the log, with no hole.",
      do: [
        { op: "slots", id: "r2", cells: [{ label: "0", state: "executed" }, { label: "1", state: "executed" }] },
        { op: "set", id: "r2", lines: ["prefix: 0, 1", "v = 2"] },
      ] },
    { say: "Entry 2 arrives, and `r2` executes entries 2 and 3.",
      do: [
        { op: "msg", from: "wp", to: "r2", label: "chosen⟨2, v = 3⟩" },
        { op: "slots", id: "r2", cells: [{ label: "0", state: "executed" }, { label: "1", state: "executed" }, { label: "2", state: "executed" }, { label: "3", state: "executed" }] },
        { op: "set", id: "r2", lines: ["up to entry 3", "v = 4"] },
      ] },
    { say: "The client reads at `r2` again.",
      do: [
        { op: "msg", from: "c1", to: "r2", label: "read r" },
      ] },
    { say: "A new read there gives the new value.",
      do: [
        { op: "msg", from: "r2", to: "c1", label: "4" },
        { op: "set", id: "c1", lines: ["read 4, 2, 4"] },
      ] },
  ],
};
export default scene;
