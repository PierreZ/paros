// Section 8.1, Figure 28a: latency against throughput, without batches. The
// points are read by eye from the plot. x grows along a line of the player, so
// the points where a curve of the figure turns back are not here.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "Latency when the load grows",
  kind: "chart",
  unit: "ms",
  max: 12,
  lines: [
    { id: "mp", name: "MultiPaxos", points: [[7, 0.3], [13, 0.8], [16, 2.7], [18, 4.6], [21, 11.1]] },
    { id: "cm", name: "Compartmentalized MultiPaxos", points: [[3, 0.3], [52, 1], [76, 1.2], [145, 1.3], [155, 1.8], [162, 3], [163, 4.8]] },
    { id: "un", name: "Unreplicated", points: [[22, 0.1], [96, 0.1], [155, 0.3], [237, 0.7], [246, 1.1]] },
  ],
  x: "throughput (thousand commands/s)",
  y: "median latency",
  steps: [
    { say: "The paper adds clients and measures both values, without batches (section 8.1). The MultiPaxos curve goes up at about 20,000 commands per second; all points are read from Figure 28a.",
      do: [{ op: "show", id: "mp" }] },
    { say: "Compartmentalized MultiPaxos keeps a latency of 1 to 2 ms up to about 150,000 commands per second (section 8.1, read from Figure 28a).",
      do: [{ op: "show", id: "cm" }, { op: "point", line: "cm", at: 3 }] },
    { say: "The unreplicated system goes to about 250,000 commands per second (section 8.1, Figure 28a). At their peaks, the curves of the paper turn and go up; we leave out the points that go back.",
      do: [{ op: "show", id: "un" }] },
  ],
};
export default scene;
