// Section 3.1, Table 2: each outcome of the storage fault model, with one of its causes.
import type { Cell, Op, Scene } from "../../papers";

const blocks = (...names: string[]) => (bad?: string): Cell[] => names.map((n) => (n === bad ? { label: n, state: "faulty" as const } : { label: n }));
const data = blocks("d1", "d2", "d3");
const meta = blocks("dir", "inode", "journal", "super");
const damage = (block: string): Op[] => [
  { op: "slots", id: "d", cells: data() },
  { op: "slots", id: "m", cells: meta(block) },
  { op: "set", id: "s1", lines: [] },
];

const scene: Scene = {
  title: "What a storage fault looks like to a node",
  grid: [2, 2],
  marks: { wrong: "no error reported" },
  actors: [
    { id: "s1", kind: "server", label: "S1", at: [0, 0] },
    { id: "fs", kind: "log", label: "file system", at: [1, 0] },
    { id: "d", kind: "log", label: "data blocks", at: [0, 1] },
    { id: "m", kind: "log", label: "metadata", at: [1, 1] },
  ],
  steps: [
    { say: "Table 2 of the paper, one outcome in each step. The files of `S1` are data blocks, and the file system finds them with its metadata blocks.",
      do: [{ op: "slots", id: "d", cells: data() }, { op: "slots", id: "m", cells: meta() }] },
    { say: "Corrupted data: a misdirected or a lost write damages a data block.",
      do: [{ op: "slots", id: "d", cells: data("d2") }] },
    { say: "The file system ext returns the bad bytes and no error.",
      do: [
        { op: "msg", from: "fs", to: "s1", label: "bad bytes" },
        { op: "set", id: "s1", lines: ["corrupted data"] },
        { op: "mark", id: "fs", state: "wrong" },
      ] },
    { say: "Inaccessible data: the block has a latent sector error, or ZFS or btrfs finds the corruption. The node gets an error and no bytes.",
      do: [
        { op: "mark", id: "fs", state: "idle" },
        { op: "msg", from: "fs", to: "s1", label: "error" },
        { op: "set", id: "s1", lines: ["inaccessible", "data"] },
      ] },
    { say: "Now the metadata. A directory entry is corrupted.",
      do: damage("dir") },
    { say: "So a file or a directory is missing.",
      do: [{ op: "msg", from: "fs", to: "s1", label: "not found" }, { op: "set", id: "s1", lines: ["missing file"] }] },
    { say: "The inode is corrupted, and it fails a sanity check.",
      do: damage("inode") },
    { say: "The file exists, but the node cannot open it.",
      do: [{ op: "msg", from: "fs", to: "s1", label: "cannot open" }, { op: "set", id: "s1", lines: ["unopenable file"] }] },
    { say: "The field `i_size` of the inode is corrupted. The file opens, with more or fewer bytes than the node wrote.",
      do: [{ op: "msg", from: "fs", to: "s1", label: "wrong size" }, { op: "set", id: "s1", lines: ["wrong file size"] }] },
    { say: "The journal of the file system is corrupted and `fsck` did not run.",
      do: damage("journal") },
    { say: "The file system is read-only.",
      do: [{ op: "msg", from: "fs", to: "s1", label: "read-only" }, { op: "set", id: "s1", lines: ["cannot write"] }] },
    { say: "The worst case: the superblock is corrupted and `fsck` did not run.",
      do: damage("super") },
    { say: "The file system does not mount.",
      do: [{ op: "msg", from: "fs", to: "s1", label: "cannot mount" }, { op: "set", id: "s1", lines: ["no files"] }] },
  ],
};
export default scene;
