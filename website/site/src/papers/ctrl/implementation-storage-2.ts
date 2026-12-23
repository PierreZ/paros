// Section 4.1, the last paragraph: how each kind of fault is found.
import type { Scene } from "../../papers";

const ok = (l: string) => ({ label: l });
const bad = (l: string) => ({ label: l, state: "faulty" as const });
const zero = { label: "0", state: "empty" as const };
const clean = [ok("1"), ok("2"), ok("3"), ok("4"), zero];

const scene: Scene = {
  title: "Four faults, and the check that finds each one",
  grid: [1, 2],
  actors: [
    { id: "d", kind: "log", label: "log on the disk", at: [0, 0] },
    { id: "m", kind: "log", label: "buffer in memory", at: [0, 1] },
  ],
  steps: [
    { say: "Our example of the last paragraph of section 4.1. Each entry has a CRC32 checksum, and CLSTORE reads the log into memory.",
      do: [
        { op: "slots", id: "d", cells: clean },
        { op: "slots", id: "m", cells: clean },
        { op: "set", id: "m", lines: ["all checksums match"] },
      ] },
    { say: "Fault 1: the disk cannot read entry 2, and the read returns the error `EIO`.",
      do: [
        { op: "slots", id: "d", cells: [ok("1"), bad("EIO"), ok("3"), ok("4"), zero] },
        { op: "slots", id: "m", cells: [ok("1"), ok("?"), ok("3"), ok("4"), zero] },
        { op: "set", id: "m", lines: ["entry 2: no data"] },
      ] },
    { say: "CLSTORE catches the error and fills the buffer of the entry with zeros. So the checksum does not match.",
      do: [
        { op: "slots", id: "m", cells: [ok("1"), bad("0"), ok("3"), ok("4"), zero] },
        { op: "set", id: "m", lines: ["entry 2: mismatch"] },
      ] },
    { say: "Fault 2, a lost write, on the clean log again: entry 4 never reached the disk. The preallocated zeros are still there, and the checksum does not match.",
      do: [
        { op: "slots", id: "d", cells: [ok("1"), ok("2"), ok("3"), bad("0"), zero] },
        { op: "slots", id: "m", cells: [ok("1"), ok("2"), ok("3"), bad("0"), zero] },
        { op: "set", id: "m", lines: ["entry 4: mismatch"] },
      ] },
    { say: "Fault 3, a misdirected write, on the clean log again: the bytes of entry 4 go to the place of entry 2 and overwrite a part of it. The checksums of both places do not match.",
      do: [
        { op: "slots", id: "d", cells: [ok("1"), bad("2/4"), ok("3"), bad("0"), zero] },
        { op: "slots", id: "m", cells: [ok("1"), bad("2/4"), ok("3"), bad("0"), zero] },
        { op: "set", id: "m", lines: ["2 and 4: mismatch"] },
      ] },
    { say: "Fault 4, rare, on the clean log again: the entries are block aligned, and entry 4 replaces entry 2 completely. The checksum at this place matches.",
      do: [
        { op: "slots", id: "d", cells: [ok("1"), ok("4"), ok("3"), bad("0"), zero] },
        { op: "slots", id: "m", cells: [ok("1"), ok("4"), ok("3"), bad("0"), zero] },
        { op: "set", id: "m", lines: ["place 2: match"] },
      ] },
    { say: "A sanity check catches it: the indexes must be in order and increase. The sequence 1, 4, 3 is not in order.",
      do: [
        { op: "slots", id: "m", cells: [ok("1"), bad("4"), ok("3"), bad("0"), zero] },
        { op: "set", id: "m", lines: ["indexes not in order"] },
      ] },
  ],
};
export default scene;
