// Section 2.1: the lost write and the misdirected write. The paper names them;
// the blocks are our example.
import type { Scene } from "../../papers";

const c = (label: string) => ({ label });
const bad = (label: string) => ({ label, state: "faulty" as const });

const scene: Scene = {
  title: "A lost write and a misdirected write",
  grid: [2, 2],
  actors: [
    { id: "s1", kind: "server", label: "S1", at: [0, 0] },
    { id: "s2", kind: "server", label: "S2", at: [1, 0] },
    { id: "d1", kind: "log", label: "disk 1", at: [0, 1] },
    { id: "d2", kind: "log", label: "disk 2", at: [1, 1] },
  ],
  steps: [
    { say: "Our example: each disk has three blocks with `A`, `B` and `C`.",
      do: [
        { op: "slots", id: "d1", cells: [c("A"), c("B"), c("C")] },
        { op: "slots", id: "d2", cells: [c("A"), c("B"), c("C")] },
      ] },
    { say: "Each node writes `B'` in the second block.",
      do: [{ op: "msg", from: "s1", to: "d1", label: "block 2 = B'" }, { op: "msg", from: "s2", to: "d2", label: "block 2 = B'" }] },
    { say: "Disk 1 loses the write, and the old block stays. Disk 2 writes to the wrong place: block 3 is overwritten, and block 2 is old.",
      do: [
        { op: "set", id: "d1", lines: ["lost write"] },
        { op: "set", id: "d2", lines: ["misdirected"] },
        { op: "slots", id: "d1", cells: [c("A"), bad("B"), c("C")] },
        { op: "slots", id: "d2", cells: [c("A"), bad("B"), bad("B'")] },
      ] },
    { say: "Both disks answer that the write is done. The device did not detect the fault.",
      do: [
        { op: "msg", from: "d1", to: "s1", label: "done" },
        { op: "msg", from: "d2", to: "s2", label: "done" },
        { op: "set", id: "s1", lines: ["B' is safe?"] },
        { op: "set", id: "s2", lines: ["B' is safe?"] },
      ] },
  ],
};
export default scene;
