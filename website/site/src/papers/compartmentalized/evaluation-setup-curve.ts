// Section 8.1, Figure 28a: how to read a curve of latency against throughput.
// The points are read by eye from the plot.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "How to read a curve of the paper",
  kind: "chart",
  unit: "ms",
  max: 12,
  lines: [
    { id: "mp", name: "MultiPaxos, no batches", points: [[7000, 0.3], [13000, 0.8], [16000, 2.7], [18000, 4.6], [21000, 11.1]] },
  ],
  x: "throughput (commands/s)",
  y: "median latency",
  steps: [
    { say: "This is the MultiPaxos curve of the paper, without batches (section 8.1). Each point is one number of clients; we read the values from Figure 28a.",
      do: [{ op: "show", id: "mp" }] },
    { say: "On the left there are few clients. The latency is low: about 0.3 ms in the paper, read from Figure 28a.",
      do: [{ op: "point", line: "mp", at: 0, note: "few clients" }] },
    { say: "With many clients, the latency grows a lot, but the throughput almost does not (Figure 28a). This is the peak: about 25,000 commands per second in the text (section 8.1), about 21,000 in the plot.",
      do: [{ op: "point", line: "mp", at: 4, note: "many clients" }] },
  ],
};
export default scene;
