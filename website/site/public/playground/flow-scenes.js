// The scenes of the flow playground: short stories of one journal, each a
// list of steps. A step says what comes, then makes its moves on the engine.
// The moves of a step come from the view at that time (which message to
// deliver or to lose), so a scene plays the same each time: the engine is
// deterministic. Each scene ends with a check of what it shows.

const of = (view, kind, pick = () => true) => view.wire.filter((m) => m.kind === kind && pick(m));
const heard = (view, text) => view.heard.some((line) => line.includes(text));
const lane = (view, id) => view.lanes.find((one) => one.id === id);
const learned = (view, id, value) => view.log.some((slot) => slot.values.some(([v, by]) => v.includes(value) && by.includes(id)));

/** Every message of `kind` lands, oldest first. */
const deliver = (kind, pick) => (view) => of(view, kind, pick).map((m) => ({ do: "deliver", id: m.id }));
/** Every message of `kind` is lost. */
const drop = (kind, pick) => (view) => of(view, kind, pick).map((m) => ({ do: "drop", id: m.id }));
const once = (...moves) => () => moves;
/** Tick, and carry every message, until `done` holds: the clocks of the roles at work. */
const until = (done, max = 40) => ({ repeat: true, done, max });

const WRITE = [
  { say: "The client sends a write to a batcher. Batchers take the work of packing writes off the leader.", moves: once({ do: "write", value: "hello" }, { do: "next" }) },
  { say: "At its next beat the batcher sends what it holds to the leader as one batch. Each beat also sends the leader's heartbeats.", moves: once({ do: "tick" }) },
  { say: "The leader gives the batch the next slot of the log. It does not ask the acceptors itself: it hands the slot to a proxy leader.", moves: deliver("Batch") },
  { say: "The proxy leader sends an Accept to the column of the grid that the leader picked. In a grid, the votes of one column are a quorum of phase 2, and each column meets each row.", moves: deliver("Accept", (m) => m.from.startsWith("n")) },
  { say: "Each acceptor of the column writes its vote to its disk, then answers.", moves: deliver("Accept", (m) => m.from.startsWith("p")) },
  { say: "The proxy leader has the votes of a whole column: the value is chosen. It sends a Commit to every acceptor, the spare too, and to every replica.", moves: deliver("Accepted") },
  { say: "Every replica learns the slot and runs it. Only one replica sends the results, to the unbatcher of its turn.", moves: deliver("Commit") },
  { say: "The unbatcher splits the results of the batch into one answer for each write.", moves: deliver("Results") },
  { say: "The client hears where its record is. The rest of the wire is heartbeats: they land now.", moves: (view) => [...deliver("Reply")(view), { do: "settle" }] },
];

export const SCENES = [
  {
    id: "write",
    title: "A write, role by role",
    steps: WRITE,
    shows: "the client hears position 0, and every replica learned hello",
    check: (view) => heard(view, "written at position 0") && ["r0", "r1", "r2"].every((id) => learned(view, id, "hello")),
  },
  {
    id: "batch",
    title: "Two writes in one batch",
    steps: [
      { say: "The client sends four writes, one to each batcher in turn. Batcher 0 gets the first and the fourth: two writes fill its batch, and it sends both as one batch. Batchers 1 and 2 hold one write each until their beat.", moves: once(...["a", "b", "c", "d"].flatMap((value) => [{ do: "write", value }, { do: "next" }])) },
      { say: "The leader gives the batch of two writes one slot.", moves: deliver("Batch") },
      { say: "Every message lands. Then a beat sends the batches of batchers 1 and 2, and they get a slot each.", moves: once({ do: "settle" }, { do: "tick" }, { do: "settle" }) },
    ],
    shows: "one slot holds writes a and d, and the client hears an answer for each of the four writes",
    check: (view) =>
      view.log.some((slot) => slot.values.length === 1 && /\ba\b/.test(slot.values[0][0]) && /\bd\b/.test(slot.values[0][0])) &&
      view.heard.filter((line) => line.startsWith("The client hears: written")).length === 4,
  },
  {
    id: "read",
    title: "A read that skips the leader",
    steps: [
      ...WRITE.slice(0, 1),
      { say: "The write is chosen and every message lands.", moves: once({ do: "tick" }, { do: "settle" }) },
      { say: "The client reads at replica 1. The reader beside it asks a row of the grid how far each acceptor voted: a row meets every column, so it sees each chosen slot.", moves: once({ do: "read", replica: 1 }) },
      { say: "The acceptors of the row answer with the highest slot that they voted for.", moves: deliver("PreRead") },
      { say: "The reader asks replica 1 to answer once its log reaches that slot.", moves: deliver("PreReadAck") },
      { say: "Replica 1 has the slot: it answers. The read takes no slot and no Accept: it does not go into the log. Acceptor 1 answered only as a member of the row.", moves: deliver("Read") },
    ],
    shows: "replica 1 serves the read, and the log still has one slot",
    check: (view) => heard(view, "the read is served at slot 0") && view.log.length === 1,
  },
  {
    id: "lost-vote",
    title: "Lost votes",
    steps: [
      ...WRITE.slice(0, 5),
      { say: "The network loses every vote on its way to the proxy leader. A proxy leader has no clock: it never asks again.", moves: drop("Accepted") },
      { say: "Nothing is chosen. The leader's clock sees its round stall, and it starts a new round at a higher ballot.", moves: until((view) => heard(view, "written at position 0")) },
    ],
    shows: "the write is chosen after a new round",
    check: (view) => heard(view, "written at position 0"),
  },
  {
    id: "dead-acceptor",
    title: "A dead acceptor, and the spare",
    steps: [
      { say: "A write is chosen while every acceptor runs.", moves: once({ do: "write", value: "before" }, { do: "next" }, { do: "tick" }, { do: "settle" }) },
      { say: "Acceptor 3 crashes. Its column cannot vote now.", moves: once({ do: "crash", who: "n3" }) },
      { say: "The leader moves the journal to a new grid without acceptor 3, with the spare in it. It first registers the new grid at the matchmakers, as Matchmaker Paxos asks.", moves: once({ do: "replace", dead: "n3" }) },
      { say: "The matchmakers answer with the grids of older ballots. The leader runs phase 1 on them, so no chosen value is lost.", moves: once({ do: "settle" }) },
      { say: "A write goes through the new grid.", moves: once({ do: "write", value: "after" }, { do: "next" }, { do: "tick" }, { do: "settle" }) },
    ],
    shows: "acceptor 5 is in the grid, acceptor 3 is not, the first write is still in the log, and the second write is answered",
    check: (view) =>
      !lane(view, "n5").spare && lane(view, "n3").spare && view.log.some((slot) => slot.values.some(([v]) => v.includes("before"))) && heard(view, "written at position 1"),
  },
  {
    id: "dead-proxy",
    title: "A dead proxy leader",
    steps: [
      ...WRITE.slice(0, 3),
      {
        say: "The proxy leader that got the slot crashes before the Accept reaches it. It holds nothing on disk.",
        moves: (view) => of(view, "Accept", (m) => m.from.startsWith("n")).slice(0, 1).map((m) => ({ do: "crash", who: m.to })),
      },
      { say: "The Accept to the dead proxy leader is lost, and every other message lands.", moves: once({ do: "settle" }) },
      { say: "The leader's round stalls. Its clock starts a new round, which goes to another proxy leader.", moves: until((view) => heard(view, "written at position 0")) },
    ],
    shows: "the write is answered with a proxy leader down",
    check: (view) => heard(view, "written at position 0") && view.lanes.some((one) => one.kind === "proxy" && !one.up),
  },
  {
    id: "leader-change",
    title: "The leader dies",
    steps: [
      { say: "The leader, acceptor 1, crashes.", moves: once({ do: "crash", who: "n1" }) },
      { say: "No heartbeat comes. The election clock of the next acceptor runs out: it asks the matchmakers, runs phase 1 at a higher ballot, and leads.", moves: until((view) => view.lanes.some((one) => one.leads && one.up)) },
      { say: "A write goes to the new leader.", moves: once({ do: "write", value: "new leader" }, { do: "next" }, { do: "tick" }, { do: "settle" }) },
      { say: "Acceptor 1 is still in the grid. If the leader gave the slot the column of acceptor 1, the round stalls: the leader starts a new ballot, and the slot goes to a column that can vote.", moves: until((view) => heard(view, "written at position 0")) },
    ],
    shows: "another acceptor leads, and the write is answered",
    check: (view) => view.leader !== "n1" && heard(view, "written at position 0"),
  },
  {
    id: "catch-up",
    title: "A replica catches up",
    steps: [
      { say: "Replica 2 crashes. It keeps its disk.", moves: once({ do: "crash", who: "r2" }) },
      { say: "A write is chosen while replica 2 is down. The other replicas learn it.", moves: once({ do: "write", value: "missed" }, { do: "next" }, { do: "tick" }, { do: "settle" }) },
      { say: "Replica 2 starts again from its disk. It does not have the slot.", moves: once({ do: "restart", who: "r2" }) },
      { say: "The next heartbeats tell it how far the log goes. It asks for the slots that it missed and learns them.", moves: until((view) => learned(view, "r2", "missed")) },
    ],
    shows: "replica 2 learned the write that it missed",
    check: (view) => learned(view, "r2", "missed"),
  },
];

/** The scene of `id`, or null. */
export const sceneOf = (id) => SCENES.find((scene) => scene.id === id) ?? null;
