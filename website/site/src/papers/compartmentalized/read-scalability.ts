// Section 8.5, Figure 32a: linearizable reads without batches. The points are
// read by eye from the plot, but the last one of "100% reads" is the 650,000 of
// the text. MultiPaxos is flat, so it is a bar: a chart has at most four lines.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "More replicas, without batches",
  kind: "chart",
  unit: "commands/s",
  max: 700000,
  bars: [{ id: "mp", label: "MultiPaxos", value: 25000, note: "one value for each load" }],
  lines: [
    { id: "r0", name: "0% reads", points: [[2, 139000], [3, 141000], [4, 146000], [5, 153000], [6, 158000]] },
    { id: "r60", name: "60% reads", points: [[2, 138000], [3, 180000], [4, 211000], [5, 229000], [6, 245000]] },
    { id: "r90", name: "90% reads", points: [[2, 162000], [3, 222000], [4, 277000], [5, 328000], [6, 380000]] },
    { id: "r100", name: "100% reads", points: [[2, 253000], [3, 355000], [4, 456000], [5, 565000], [6, 650000]] },
  ],
  x: "number of replicas",
  y: "peak throughput",
  steps: [
    { say: "MultiPaxos treats a read as a write, so the paper has one value for all the loads: about 25,000 commands per second (sections 8.1 and 8.5).",
      do: [{ op: "show", id: "mp" }] },
    { say: "Compartmentalized MultiPaxos with writes only: about 150,000 in the paper, and more replicas change little (section 8.5; points read from Figure 32a).",
      do: [{ op: "show", id: "r0" }] },
    { say: "With 60% reads, the line of the paper starts to go up (section 8.5, read from Figure 32a).",
      do: [{ op: "show", id: "r60" }] },
    { say: "With 90% reads, it goes up more: about 380,000 with 6 replicas (section 8.5, read from Figure 32a).",
      do: [{ op: "show", id: "r90" }] },
    { say: "With reads only, the growth is linear, up to about 650,000 with 6 replicas in the text of the paper (section 8.5). The plot shows a little more.",
      do: [{ op: "show", id: "r100" }] },
    { say: "Look at 90% and 100% reads with 6 replicas: only 10% of writes, but the two values are far apart. The next page tells why.",
      do: [{ op: "point", line: "r90", at: 4, note: "10% writes" }, { op: "point", line: "r100", at: 4, note: "no write" }] },
  ],
};
export default scene;
