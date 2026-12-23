// Section 3.3.2: how CLSTORE detects each fault of Table 2.
import type { Cell, Op, Scene } from "../../papers";

const cells = (names: string[], bad?: string): Cell[] => names.map((n) => (n === bad ? { label: n, state: "faulty" } : { label: n }));
const log = (bad?: string): Op => ({ op: "slots", id: "l", cells: cells(["e1", "e2", "e3"], bad) });
const snap = (bad?: string): Op => ({ op: "slots", id: "s", cells: cells(["c1", "c2", "c3"], bad) });

const scene: Scene = {
  title: "How a fault is detected",
  grid: [3, 2],
  actors: [
    { id: "s1", kind: "server", label: "S1", at: [1, 0] },
    { id: "l", kind: "log", label: "log", at: [0, 1] },
    { id: "s", kind: "log", label: "snapshot", at: [1, 1] },
    { id: "m", kind: "log", label: "metainfo", at: [2, 1] },
  ],
  steps: [
    { say: "Our drawing of section 3.3.2: each log entry has a checksum, and so has each chunk of the snapshot. The metainfo has one checksum for the whole file.",
      do: [log(), snap(), { op: "slots", id: "m", cells: cells(["all"]) }] },
    { say: "Inaccessible data: the read of entry `e2` returns the error code `EIO`.",
      do: [{ op: "msg", from: "l", to: "s1", label: "EIO" }, log("e2"), { op: "set", id: "s1", lines: ["e2: error"] }] },
    { say: "Corrupted data: the read of chunk `c3` returns bytes, and the checksum does not match them.",
      do: [{ op: "msg", from: "s", to: "s1", label: "bytes of c3" }, snap("c3"), { op: "set", id: "s1", lines: ["c3: bad", "checksum"] }] },
    { say: "Now the metadata faults. A file or a directory is missing or does not open: `open` returns an error code.",
      do: [log(), snap(), { op: "msg", from: "m", to: "s1", label: "open: error" }, { op: "set", id: "s1", lines: ["open failed"] }] },
    { say: "The log file has fewer or more bytes. CLSTORE allocates the log and metainfo files before their use, with a fixed size, so another size is a fault.",
      do: [{ op: "msg", from: "l", to: "s1", label: "size" }, { op: "set", id: "s1", lines: ["not the", "fixed size"] }] },
    { say: "A snapshot has no fixed size. CLSTORE stores its size separately, and compares it with the size that the file system reports.",
      do: [{ op: "msg", from: "s", to: "s1", label: "size" }, { op: "set", id: "s1", lines: ["not the", "stored size"] }] },
    { say: "The file system is read-only or does not mount. CLSTORE handles it as a missing data directory.",
      do: [{ op: "set", id: "s1", lines: ["no data", "directory"] }] },
    { say: "In most cases of a metadata fault, CLSTORE crashes the node.",
      do: [{ op: "mark", id: "s1", state: "down" }] },
  ],
};
export default scene;
