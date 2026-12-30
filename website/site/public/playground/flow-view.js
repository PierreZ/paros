// The reading of the flow engine's view (crates/support/paros-wasm/src/paxos/flow.rs),
// with no page and no wasm, so that node --test checks it.

/** The groups of lanes, in the order of a write: who sends to whom. */
export const GROUPS = [
  { kind: "client", title: "Client" },
  { kind: "batcher", title: "Batchers" },
  { kind: "acceptor", title: "Leader and acceptors" },
  { kind: "matchmaker", title: "Matchmakers" },
  { kind: "proxy", title: "Proxy leaders" },
  { kind: "replica", title: "Replicas" },
  { kind: "unbatcher", title: "Unbatchers" },
];

/** The course page of each kind of role, under the site root. */
export const COURSE = {
  client: "paxos/papers/compartmentalized/six-steps/",
  batcher: "paxos/papers/compartmentalized/batchers/",
  acceptor: "paxos/papers/compartmentalized/acceptor-grid/",
  matchmaker: "paxos/papers/matchmaker/matchmaker-quorum/",
  proxy: "paxos/papers/compartmentalized/proxy-leaders/",
  replica: "paxos/papers/compartmentalized/more-replicas/",
  unbatcher: "paxos/papers/compartmentalized/unbatchers/",
  read: "paxos/papers/compartmentalized/read-skips-leader/",
};

/** The lanes of `view` in groups, each group in the order of GROUPS. */
export function grouped(view) {
  return GROUPS.map((group) => ({ ...group, lanes: view.lanes.filter((lane) => lane.kind === group.kind) }))
    .filter((group) => group.lanes.length > 0);
}

/** The column of each lane id, in the order of the groups. */
export function columns(view) {
  const at = new Map();
  for (const group of grouped(view)) for (const lane of group.lanes) at.set(lane.id, at.size);
  return at;
}

/** A word of a lane id, as the page names it. */
export function laneName(view, id) {
  return view.lanes.find((lane) => lane.id === id)?.name ?? id;
}

/** The moves of a visitor, as one word of the address, and back. */
export function encode(moves) {
  return moves.map((move) => {
    switch (move.do) {
      case "deliver": return `d${move.id}`;
      case "drop": return `x${move.id}`;
      case "next": return "n";
      case "settle": return "s";
      case "tick": return "t";
      case "write": return `w${encodeURIComponent(move.value).replaceAll(".", "%2E")}`;
      case "read": return `r${move.replica}`;
      case "crash": return `c${move.who}`;
      case "restart": return `u${move.who}`;
      case "campaign": return `e${move.who}`;
      case "replace": return `R${move.dead}`;
      default: throw new Error(`no word for ${move.do}`);
    }
  }).join(".");
}

/** The moves in an address: the raw text after `#moves=`, never decoded twice. */
export function movesOf(hash) {
  return decode(/^#moves=(.*)$/.exec(hash)?.[1] ?? "");
}

export function decode(text) {
  if (!text) return [];
  const moves = [];
  for (const word of text.split(".")) {
    const [head, rest] = [word[0], word.slice(1)];
    const number = rest === "" ? NaN : Number(rest);
    const move = {
      d: { do: "deliver", id: number }, x: { do: "drop", id: number }, n: { do: "next" }, s: { do: "settle" },
      t: { do: "tick" }, r: { do: "read", replica: number }, c: { do: "crash", who: rest },
      u: { do: "restart", who: rest }, e: { do: "campaign", who: rest }, R: { do: "replace", dead: rest },
    }[head] ?? (head === "w" ? { do: "write", value: safeDecode(rest) } : null);
    if (move && !Object.values(move).some((v) => Number.isNaN(v))) moves.push(move);
  }
  return moves;
}

function safeDecode(text) {
  try { return decodeURIComponent(text); } catch { return text; }
}

/** The values of the log, one line per slot: what it holds, and who learned it. */
export function logLines(view) {
  return view.log.map((slot) => ({
    slot: slot.slot,
    two: slot.values.length > 1,
    values: slot.values.map(([value, lanes]) => ({ value, by: lanes.map((id) => laneName(view, id)) })),
  }));
}
