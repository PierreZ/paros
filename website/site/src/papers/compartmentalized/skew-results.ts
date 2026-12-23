// Section 8.6, Figure 35. The points are read by eye from the plot, but the ends
// of CRAQ are the 300,000 and the 100,000 of the text.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "The load moves to one key",
  kind: "chart",
  unit: "commands/s",
  max: 500000,
  lines: [
    { id: "cm", name: "Compartmentalized MultiPaxos", points: [[0, 433000], [0.125, 435000], [0.25, 429000], [0.375, 435000], [0.5, 446000], [0.625, 446000], [0.75, 447000], [0.875, 454000], [1, 457000]] },
    { id: "cr", name: "CRAQ", points: [[0, 300000], [0.125, 269000], [0.25, 238000], [0.375, 195000], [0.5, 172000], [0.625, 145000], [0.75, 127000], [0.875, 111000], [1, 100000]] },
  ],
  x: "skew p",
  y: "peak throughput",
  steps: [
    { say: "The load has 95% reads. The paper measures Compartmentalized MultiPaxos with 6 replicas: the line is flat for every skew `p` (section 8.6, read from Figure 35).",
      do: [{ op: "show", id: "cm" }] },
    { say: "The paper measures CRAQ with 6 chain nodes: the line falls when the skew grows (section 8.6, points read from Figure 35).",
      do: [{ op: "show", id: "cr" }] },
    { say: "`p = 0`: the keys get equal loads. The paper gives about 300,000 commands per second for CRAQ (section 8.6); its plot shows a little less.",
      do: [{ op: "point", line: "cr", at: 0, note: "p = 0" }] },
    { say: "`p = 0.5`: half of the commands use one key. More reads go to the tail: about 172,000 (section 8.6, read from Figure 35).",
      do: [{ op: "point", line: "cr", at: 4, note: "p = 0.5" }] },
    { say: "`p = 1`: all the commands use one key, and all the reads go to the tail. The paper gives about 100,000 for CRAQ (section 8.6).",
      do: [{ op: "point", line: "cr", at: 8, note: "p = 1" }] },
  ],
};
export default scene;
