// Section 8.5, Figure 32b: linearizable reads with batches of 50. The points are
// read from the plot, but the last one of "100% reads" is the 17.5
// million of the text.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "More replicas, with batches",
  kind: "chart",
  unit: "million commands/s",
  max: 20,
  lines: [
    { id: "r100", name: "100% reads", points: [[2, 6.7], [3, 9.5], [4, 12.5], [5, 15.2], [6, 17.5]] },
    { id: "r90", name: "90% reads", points: [[2, 3.4], [3, 4.7], [4, 5.7], [5, 6.7], [6, 7.5]] },
    { id: "r60", name: "60% reads", points: [[2, 2.7], [3, 3.2], [4, 3.6], [5, 3.8], [6, 4]] },
    { id: "r0", name: "0% reads", points: [[2, 1.9], [3, 1.9], [4, 2], [5, 2], [6, 2]] },
    { id: "mp", name: "MultiPaxos, each load", points: [[2, 0.2], [3, 0.2], [4, 0.2], [5, 0.2], [6, 0.2]] },
  ],
  x: "number of replicas",
  y: "peak throughput",
  steps: [
    { say: "The same test with batches of 50 commands (section 8.5). MultiPaxos has about 0.2 million commands per second in the paper.",
      do: [{ op: "show", id: "mp" }, { op: "point", line: "mp", at: 4, note: "MultiPaxos" }] },
    { say: "With writes only, more replicas change almost nothing: about 2 million in the paper (section 8.5, read from Figure 32b).",
      do: [{ op: "show", id: "r0" }, { op: "point", line: "r0", at: 4, note: "writes only" }] },
    { say: "With 60% and 90% reads, the lines go up, but they bend (section 8.5, read from Figure 32b).",
      do: [{ op: "show", id: ["r60", "r90"] }] },
    { say: "With reads only, the growth is linear, up to about 17.5 million with 6 replicas in the text of the paper (section 8.5). The plot shows about 18 million.",
      do: [{ op: "show", id: "r100" }] },
  ],
};
export default scene;
