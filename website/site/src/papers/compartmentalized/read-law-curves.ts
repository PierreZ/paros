// Section 8.5, Figure 33: the formula T = nα / (n·f_w + f_r) with α = 100,000,
// rounded to a thousand. It is not a measurement. A chart has at most four
// lines, so the other loads are bars, at 30 replicas.
import type { Scene } from "../../papers";

const T = (n: number, fw: number) => Math.round((n * 100) / (n * fw + 1 - fw)) * 1000;
const curve = (fw: number): [number, number][] => [2, 6, 10, 15, 20, 25, 30].map((n) => [n, T(n, fw)]);

const scene: Scene = {
  title: "The law, when the replicas grow",
  kind: "chart",
  unit: "commands/s",
  max: 3000000,
  bars: [
    { id: "w100", label: "100% writes", value: T(30, 1), note: "for each number of replicas" },
    { id: "w5", label: "5% writes", value: T(30, 0.05), note: "30 replicas; the limit is 2,000,000" },
    { id: "w25", label: "25% writes", value: T(30, 0.25), note: "30 replicas; the limit is 400,000" },
    { id: "w50", label: "50% writes", value: T(30, 0.5), note: "30 replicas; not in Figure 33" },
  ],
  lines: [
    { id: "w0", name: "0% writes", points: curve(0) },
    { id: "w1", name: "1% writes", points: curve(0.01) },
    { id: "w2", name: "2% writes", points: curve(0.02) },
    { id: "w10", name: "10% writes", points: curve(0.1) },
  ],
  x: "number of replicas",
  y: "peak throughput T",
  steps: [
    { say: "This is the formula of the paper with `α = 100,000`: our arithmetic, not a measurement. Figure 33 has a curve for 0%, 1%, 2%, 5%, 10%, 25% and 100% writes (section 8.5).",
      do: [{ op: "show", id: "w0" }] },
    { say: "Reads only: a straight line. With 6 replicas, the formula gives 6 times the work of one replica.",
      do: [{ op: "point", line: "w0", at: 1, note: "6 replicas" }] },
    { say: "Writes only: the formula gives 100,000 for each number of replicas.",
      do: [{ op: "show", id: "w100" }] },
    { say: "10% writes and 6 replicas: the formula gives 400,000. This is far less than 90% of 600,000, which is 540,000.",
      do: [{ op: "show", id: "w10" }, { op: "point", line: "w10", at: 1, note: "6 replicas" }] },
    { say: "Go along the curve to 30 replicas: 5 times the replicas, but less than 2 times the throughput. The formula never passes `α / f_w`, here 1,000,000.",
      do: [{ op: "point", line: "w10", at: 6, note: "30 replicas" }] },
    { say: "Figure 33 also has 5% and 25% writes. With 30 replicas, the formula gives about 1,224,000 and about 364,000.",
      do: [{ op: "show", id: ["w5", "w25"] }] },
    { say: "50% writes is an example of the text, not a curve of Figure 33 (section 8.5). The formula never gives more than 200,000: twice the value of a load with writes only.",
      do: [{ op: "show", id: "w50" }] },
    { say: "1% writes and 30 replicas: about 2,326,000.",
      do: [{ op: "show", id: "w1" }, { op: "point", line: "w1", at: 6, note: "1% writes" }] },
    { say: "2% writes and 30 replicas: about 1,899,000, which is 18% less and not 50% less.",
      do: [{ op: "show", id: "w2" }, { op: "point", line: "w2", at: 6, note: "2% writes" }] },
    { say: "The \"half\" of the paper is exact only at the limit, with an infinite number of replicas: `α / f_w` goes from 10,000,000 to 5,000,000." },
  ],
};
export default scene;
