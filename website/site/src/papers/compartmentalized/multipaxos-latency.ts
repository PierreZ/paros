// Section 8.1, Figure 28a: latency against throughput, without batches. The
// points are read from the plot, in the order of the paper: at its peak, a curve
// turns back.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "Latency when the load grows",
  kind: "chart",
  unit: "ms",
  max: 12,
  lines: [
    { id: "mp", name: "MultiPaxos", points: [[7, 0.3], [13, 0.8], [16, 2.7], [18, 4.6], [21, 11.1]], free: true },
    { id: "cm", name: "Compartmentalized MultiPaxos", points: [[3, 0.3], [52, 1], [76, 1.2], [145, 1.3], [155, 1.8], [153, 2.6], [163, 3], [151, 3.7], [157, 4.4], [163, 4.8], [153, 5.5], [156, 6.1]], free: true },
    { id: "un", name: "Unreplicated", points: [[22, 0.1], [96, 0.1], [155, 0.3], [238, 0.7], [246, 1.1], [239, 1.5], [243, 1.9], [236, 2.4], [242, 2.8], [238, 3.2], [230, 4.6], [233, 5.8]], free: true },
  ],
  x: "throughput (thousand commands/s)",
  y: "median latency",
  steps: [
    { say: "The paper adds clients and measures both values, without batches (section 8.1). The MultiPaxos curve goes up at about 20,000 commands per second; all points are read from Figure 28a.",
      do: [{ op: "show", id: "mp" }] },
    { say: "Compartmentalized MultiPaxos stays below 2 ms up to about 150,000 commands per second (section 8.1, read from Figure 28a).",
      do: [{ op: "show", id: "cm" }, { op: "point", line: "cm", at: 3 }] },
    { say: "The unreplicated system goes to about 250,000 commands per second (section 8.1, Figure 28a). At their peaks, the last two curves turn and go up: the latency grows, but the throughput does not.",
      do: [{ op: "show", id: "un" }] },
  ],
};
export default scene;
