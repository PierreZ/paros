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
      case "partition": return `p${move.who}`;
      case "heal": return `h${move.who}`;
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
      p: { do: "partition", who: rest }, h: { do: "heal", who: rest },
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

/** The size of the picture of the roles, in its own units. */
export const NET = { wide: 980, top: 46, row: 78, r: 20, narrow: 360, band: 84, cell: 56 };

/**
 * Where each role stands in the picture, the size of the picture, and the
 * place of the name of each group. On a wide screen each group is a column,
 * in the order of a write; on a phone (`vertical`) each group is a row. The
 * acceptors in the grid stand in its rows and columns; the spare, and an
 * acceptor that the grid left, stand on the row under the grid.
 */
export function layout(view, vertical = false) {
  const groups = grouped(view);
  const at = new Map();
  const heads = [];
  const gridded = (group, x0, y0, gap) => {
    const inGrid = group.lanes.filter((lane) => lane.grid);
    const out = group.lanes.filter((lane) => !lane.grid);
    const rows = Math.max(0, ...inGrid.map((lane) => lane.grid[0] + 1));
    for (const lane of inGrid) at.set(lane.id, { x: x0 + (lane.grid[1] - 0.5) * gap, y: y0 + lane.grid[0] * gap });
    out.forEach((lane, j) => at.set(lane.id, { x: x0 + (j - (out.length - 1) / 2) * gap, y: y0 + rows * gap }));
    return rows + (out.length ? 1 : 0);
  };
  if (!vertical) {
    const step = NET.wide / groups.length;
    groups.forEach((group, i) => {
      const x = step * (i + 0.5);
      heads.push({ x, y: 16, title: group.title });
      if (group.kind === "acceptor") {
        gridded(group, x, NET.top + NET.r, NET.row);
        // The columns of the grid stand closer than its rows.
        for (const lane of group.lanes) {
          const p = at.get(lane.id);
          p.x = x + (p.x - x) * (2.4 * NET.r) / NET.row;
        }
        return;
      }
      const shift = (3 - group.lanes.length) / 2;
      group.lanes.forEach((lane, j) => at.set(lane.id, { x, y: NET.top + NET.r + (j + shift) * NET.row }));
    });
    const high = Math.max(NET.top + 3 * NET.row, ...[...at.values()].map((p) => p.y + NET.r + 22));
    return { at, wide: NET.wide, high, heads };
  }
  let top = 0;
  for (const group of groups) {
    heads.push({ x: 4, y: top + 14, title: group.title });
    const y0 = top + 26 + NET.r;
    if (group.kind === "acceptor") {
      const rows = gridded(group, NET.narrow / 2, y0, NET.cell);
      top = y0 + (rows - 1) * NET.cell + NET.r + 22;
      continue;
    }
    const n = group.lanes.length;
    group.lanes.forEach((lane, j) => at.set(lane.id, { x: (NET.narrow * (j + 0.5 + (3 - n) / 2)) / 3, y: y0 }));
    top += NET.band;
  }
  return { at, wide: NET.narrow, high: top, heads };
}

/** The grids of the matchmakers, with each member's name, row by row. */
export function gridRows(view) {
  return (view.grids ?? []).map((grid) => {
    const rows = [];
    grid.members.forEach((id, i) => {
      if (i % 2 === 0) rows.push([]);
      rows.at(-1).push(laneName(view, id));
    });
    return { ...grid, rows, at: grid.at.map((id) => laneName(view, id)) };
  });
}
