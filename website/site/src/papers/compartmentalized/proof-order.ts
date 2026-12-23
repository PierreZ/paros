// complete(G') of Figure 15 of the paper and the order S_G (Figure 16), drawn
// on one lane. The last lane is our example.
import type { TimelineScene } from "../../papers";

const row = (lane: string, labels: string[]) => labels.map((label, k) => ({
  id: `${lane}${k}`, lane, from: k * 6, to: k * 6 + 4, label, hidden: lane === "s" && k > 2,
}));
const scene: TimelineScene = {
  kind: "timeline",
  title: "From the clients to one order",
  lanes: [
    ...[1, 2, 3, 4].map((n) => ({ id: `c${n}`, label: `client c${n}` })),
    { id: "s", label: "the order S", hidden: true },
    { id: "t", label: "the two reads in the other order", hidden: true },
  ],
  marks: { wrong: "breaks the real-time order" },
  spans: [
    { id: "w0", lane: "c1", from: 0, to: 28, label: "w0" },
    { id: "w1", lane: "c2", from: 4, to: 8, label: "w1" },
    { id: "w2", lane: "c2", from: 12, to: 28, label: "w2" },
    { id: "r3", lane: "c3", from: 10, to: 14, label: "r2" },
    { id: "r4", lane: "c4", from: 16, to: 20, label: "r2" },
    ...row("s", ["w0", "w1", "w2", "c3 r2", "c4 r2"]),
    ...row("t", ["w0", "w1", "w2", "c4 r2", "c3 r2"]),
  ],
  steps: [
    { say: "The example of Figure 15 of the paper, after `w0` and `w2` got their responses. `w2` writes in log entry 2, and `r2` reads from entry 2." },
    { say: "First, put the writes in log order: `w0`, `w1`, `w2`.",
      do: [{ op: "show", id: "s" }] },
    { say: "Both reads read from entry 2, so both go after `w2`. The read of `c3` ended before the read of `c4` began, so it comes first.",
      do: [{ op: "link", from: "r3", to: "r4", label: "ends before" }, { op: "show", id: ["s3", "s4"] }] },
    { say: "This is the order `S_G` of Figure 16 of the paper, on one line." },
    { say: "Our example: the other order of the two reads is wrong. If the reads overlapped in `G`, both orders would be right.",
      do: [{ op: "show", id: "t" }, { op: "mark", id: "t3", state: "wrong" }, { op: "mark", id: "t4", state: "wrong" }] },
    { say: "Check each client in `S`. Client `c2` has `w1`, then `w2`, as in the history, and each other client has one operation.",
      do: [{ op: "hide", id: "t" }] },
    { say: "Check the real time. `w1` ended before `w2` and both reads began, and in `S` it comes before all three.",
      do: [{ op: "link", from: "w1", to: "w2" }, { op: "link", from: "w1", to: "r3" }] },
    { say: "The index of `w1` is 1, and the others have the index 2. The claim says that this is always so: a later operation never has a smaller index." },
  ],
};
export default scene;
