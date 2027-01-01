// What the playground reads from the answers of the cell, and the lines that it
// writes. Nothing here touches the page, so src/lib/playground.test.mjs runs it.
// It holds no rule of paros: `parosctl` says what is healthy, and the engine
// says which fault is possible.

/** `text` as one word of a `parosctl` line. */
export function word(text) {
  return /^[A-Za-z0-9_./:@%+=-]+$/.test(text) ? text : `'${text.replaceAll("'", `'\\''`)}'`;
}

/**
 * What the picture shows after the answer `json` of `cell status`, on top of `last`:
 * { cell, silent }. `silent` says why the cell is not known now. `cell` is null
 * until `cell init`; then the last one stays, with the journals that nobody names now.
 */
export function heard(last, json) {
  if (json.error) return { cell: last, silent: last ? json.error.message : null };
  if (!json.cell || !json.journals) return { cell: last, silent: last ? "No node says what the cell has." : null };
  if (json.every_journal_is_known || !last) return { cell: json, silent: null };
  const named = new Set(json.journals.map((one) => one.journal));
  const unnamed = last.journals.filter((one) => !named.has(one.journal)).map((one) => ({ ...one, state: "unknown" }));
  return { cell: { ...json, journals: [...json.journals, ...unnamed] }, silent: null };
}

/** `record` as the last word of `journal write`: a `-` in front is no option. */
export const record = (text) => (text.startsWith("-") ? `-- ${word(text)}` : word(text));

/** A line as the visitor reads it, with the name of the program. */
export function shown(line) {
  const bare = line.trim();
  return /^parosctl(\s|$)/.test(bare) ? bare : `parosctl ${bare}`;
}

/** The number of the node in an address of the cell, as in `10.0.1.2:4500`. */
export function numberOf(address, nodes) {
  return nodes.find((node) => node.address === address)?.node ?? null;
}

const OF_PAROS = /^paros\//;

/** Whether paros itself uses the journal. */
export const ofParos = (journal) => OF_PAROS.test(journal);

/**
 * Where a journal belongs: the cell, the universe, paros, or a tenant. `rank`
 * orders the parts, and `short` is the name in its part.
 */
export function partOf(journal) {
  const [first, second = "", ...rest] = journal.split("/");
  if (first === "paros" && /^cell\b/.test(second)) return { title: "Cell", rank: 0, short: rest.join("/") || second };
  if (first === "paros" && /^universe\b/.test(second)) return { title: "Universe", rank: 1, short: rest.join("/") || second };
  if (first === "paros") return { title: "paros", rank: 2, short: [second, ...rest].join("/") };
  return { title: `Tenant ${first}`, rank: 3, short: [second, ...rest].join("/") };
}

/**
 * The parts of the names on `node`, in order, each with the journals that have a
 * role there: [{ title, journals: [{ journal, short, roles }] }]. `answers` maps the
 * name of a journal to its answer of `journal status --json`.
 */
export function partsOn(node, answers) {
  const parts = new Map();
  const names = [...answers.keys()].sort();
  for (const journal of names) {
    const roles = rolesOn(node, answers.get(journal));
    if (!roles.length) continue;
    const { title, rank, short } = partOf(journal);
    if (!parts.has(title)) parts.set(title, { title, rank, journals: [] });
    parts.get(title).journals.push({ journal, short, roles });
  }
  return [...parts.values()].sort((a, b) => a.rank - b.rank || a.title.localeCompare(b.title));
}

/** The name of a role with its seat, as `rolesOn` writes it, and its node. */
const seats = (journal) => (journal?.roles ?? []).map((one) => ({ seat: one.spare ? `spare ${one.role}` : one.role, node: one.node }));

/**
 * What moved in one journal between two answers: for each role, the nodes that
 * left it and the nodes that took it. A vote that goes from a member to a spare
 * is a move of both seats: when the member seat goes from X to Y and the spare
 * seat from Y to X, both moves carry `swap: true` (Matchmaker Paxos puts the
 * spare in the grid, and the old member stays a spare on its node).
 */
export function moves(before, after) {
  if (!before?.roles || !after?.roles) return [];
  const all = (list, seat) => list.filter((one) => one.seat === seat).map((one) => one.node);
  const [old, now] = [seats(before), seats(after)];
  const names = [...new Set([...old, ...now].map((one) => one.seat))];
  const moved = names.flatMap((seat) => {
    const [was, is] = [all(old, seat), all(now, seat)];
    const left = was.filter((node) => !is.includes(node));
    const took = is.filter((node) => !was.includes(node));
    return left.length || took.length ? [{ journal: after.journal, seat, left, took }] : [];
  });
  const same = (a, b) => a.length > 0 && a.length === b.length && a.every((node) => b.includes(node));
  for (const member of moved) {
    const spare = moved.find((one) => one.seat === `spare ${member.seat}`);
    if (spare && same(member.left, spare.took) && same(member.took, spare.left)) {
      member.swap = true;
      spare.swap = true;
    }
  }
  return moved;
}

/**
 * The roles of one journal on `node`, from `journal status --json`. A node that is
 * down runs none, and nobody knows the ones of a node that starts or is cut. The
 * journal does not say its roles when nobody knows them.
 */
export function rolesOn(node, journal) {
  if (!journal?.roles) return [];
  const now = { down: "down", starting: "unknown" }[node.state] ?? (node.cut ? "unknown" : null);
  return journal.roles.filter((one) => one.node === node.address).map(({ role, spare, state, grid_row }) => ({
    text: spare ? `spare ${role}` : grid_row === null ? role : `${role}, row ${grid_row}`,
    seat: spare ? `spare ${role}` : role,
    spare,
    state: now ?? state,
  }));
}

// The kinds of role of a journal, in the order of the path of a write.
export const KINDS = ["batcher", "proxy leader", "acceptor", "matchmaker", "replica", "unbatcher", "controller"];

/** The short mark of one role in one place of the board. */
export function mark({ role, spare, grid_row, log_percent }) {
  if (spare) return "○";
  if (role === "acceptor" && grid_row !== null && grid_row !== undefined) return `r${grid_row}`;
  if (role === "replica" && log_percent !== null && log_percent !== undefined) return `${log_percent}%`;
  return "●";
}

/**
 * The board: one block for each journal that answered, in the order of `partsOn`,
 * with one row for each kind of role that it has, and one place for each node.
 * A place is null, or { mark, spare, state, seat }. `seat` is the name that
 * `moves` gives, so the page can light it.
 */
export function board(nodes, answers) {
  const names = [...answers.keys()].sort((a, b) => partOf(a).rank - partOf(b).rank || a.localeCompare(b));
  return names.flatMap((journal) => {
    const answer = answers.get(journal);
    if (!answer?.roles) return [];
    const { title, short } = partOf(journal);
    const kinds = KINDS.filter((kind) => answer.roles.some((one) => one.role === kind));
    const rows = kinds.map((kind) => ({
      kind,
      places: nodes.map((node) => {
        const here = answer.roles.filter((one) => one.role === kind && one.node === node.address);
        if (!here.length) return null;
        const roles = rolesOn(node, { roles: here });
        return { mark: here.map(mark).join(" "), spare: here.every((one) => one.spare), state: roles[0].state, seats: roles.map((one) => one.seat) };
      }),
    }));
    return [{ journal, part: title, short, state: answer.state, rows }];
  });
}

/** The moves to keep at `at`: the newest `count`, and each one of the last `window` ms. */
export const keep = (moved, at, count, window) => moved.filter((one, n) => n < count || at - one.at < window);

/**
 * Where each role went, for the places that it left in the last `window` ms:
 * "journal|kind|address" to "→3", "→3,4", or "→ gone". `moved` has the newest move
 * first, and the newest move of a place wins.
 */
export function ghosts(moved, at, window, nodes) {
  const gone = new Map();
  for (const one of moved) {
    if (at - one.at >= window) continue;
    const kind = one.seat.replace(/^spare /, "");
    const to = one.took.map((address) => numberOf(address, nodes)).filter((n) => n !== null);
    for (const address of one.left) {
      const key = `${one.journal}|${kind}|${address}`;
      if (!gone.has(key)) gone.set(key, to.length ? `→${to.join(",")}` : "→ gone");
    }
  }
  return gone;
}

/** The newest move that brought `seat` of `journal` to `address`, or undefined. */
export const cameFrom = (moved, journal, seat, address) => moved.find((one) => one.journal === journal && one.seat === seat && one.took.includes(address));

/** What the panel of a node says of where its seat came from, or "". */
export function cameText(one, where, at) {
  if (!one) return "";
  if (one.swap && one.seat.startsWith("spare ")) return `spare since its swap with ${where(one.left)}, at ${at}`;
  return `came from ${one.left.length ? where(one.left) : "nowhere: it is new"}, at ${at}`;
}

/**
 * The lines of "Last moves", newest first, `count` at most: a swap of a member
 * and its spare is one line, so its half on the spare seat is left out.
 */
export function listed(moved, count) {
  return moved.filter((one) => !(one.swap && one.seat.startsWith("spare "))).slice(0, count);
}

/**
 * Why the cell made the move `one`: the `reason` and the `from` of the newest of the
 * `decisions` of `cell history` that gave each role to its node, or null when the cell did
 * not decide it. Give it an answer that was asked after the move was seen, and keep the
 * result: a later decision is of another move. `undefined`: the answer does not know the
 * name of each journal, so ask again. A journal moves its votes itself, so the cell did not
 * decide a swap.
 */
export function whyMoved(one, decisions) {
  if (one.swap || !one.took.length) return null;
  // A spare comes for a member that is lost, so its seat can leave no node, or another one.
  const left = (from) => one.seat.startsWith("spare ") || one.left.includes(from);
  const gave = (decided, node) => decided.journal === one.journal && (decided.what === "roles_given_back"
    ? decided.node === node && decided.roles.includes(one.seat)
    : decided.what === "role_moved" && decided.role === one.seat && decided.to === node && left(decided.from));
  const found = one.took.map((node) => decisions.findLast((decided) => gave(decided, node)));
  if (found.includes(undefined)) return decisions.some((decided) => decided.journal === null) ? undefined : null;
  const each = found.map((decided) => decided.what === "roles_given_back" ? { reason: "disk_lost", from: decided.node } : decided);
  const { reason } = each[0];
  return each.every((why) => why.reason === reason) ? { reason, from: [...new Set(each.map((why) => why.from))] } : null;
}

/** The reason `why` of whyMoved in words, or "". */
export function whyText(why, where) {
  if (why?.reason === "node_lost") return `because ${where(why.from)} ${why.from.length > 1 ? "were" : "was"} lost`;
  if (why?.reason === "disk_lost") return `because ${where(why.from)} lost its disk`;
  return why?.reason === "even_out" ? "to even out the nodes" : "";
}

/** The words of one line of "Last moves", after its time and its journal. */
export function moveText(one, where) {
  if (one.swap) {
    return `${one.seat} and its spare swap seats: the ${one.seat} goes from ${where(one.left)} to ${where(one.took)}, and ${where(one.left)} keeps a spare ${one.seat}`;
  }
  return `${one.seat}, ${one.left.length ? where(one.left) : "new"} → ${one.took.length ? where(one.took) : "gone"}`;
}

/** A state of `parosctl` as a class name: "lost its store" is "lost-its-store". */
export const stateClass = (state) => String(state).replaceAll(/\s+/g, "-");

/** The first name of `names` that is not taken, or the last one with a number. */
export function free(names, taken) {
  const name = names.find((one) => !taken.includes(one));
  if (name) return name;
  for (let n = 2; ; n += 1) if (!taken.includes(`${names.at(-1)}${n}`)) return `${names.at(-1)}${n}`;
}

/** Simulated milliseconds as a time. */
export function time(ms) {
  const s = ms / 1000;
  return s < 60 ? `${s.toFixed(1)} s` : `${Math.floor(s / 60)} min ${String(Math.floor(s % 60)).padStart(2, "0")} s`;
}

// ---- the tour of docs/demo.md ----

const ORDERS = "acme/default/orders";
// An answer from before the last fault says nothing of the cell after it.
const healthy = ({ cell, old, silent }) => (cell?.state === "healthy" && !old && !silent ? null : "Wait until the cell is healthy.");
const can = (fault, node) => ({ acts, controllerNode }) => {
  const at = node === "controller" ? controllerNode : node;
  return at !== null && acts.some((act) => act.fault === fault && act.node === at) ? null : "Wait for the node.";
};
const all = (...checks) => (view) => checks.reduce((why, check) => why ?? check(view), null);
const down = ({ nodes }) => nodes.find((node) => node.state === "down")?.node ?? null;

/**
 * The steps of the guided tour. Each one is a line of `parosctl` (`run`) or a
 * fault (`act`, from the view), what it says, and why it must wait (`why`), or
 * null. A view is { nodes, acts, cell, old, silent, controllerNode }: `old` says that the
 * cell answered before the last fault, and `silent` why it does not answer now.
 */
export const TOUR = [
  { say: "The nodes run with empty disks. Form a cell from them.", run: "cell init" },
  { say: "Create a tenant.", run: "tenant create acme" },
  { say: "Create a journal. The picture then shows its roles on the nodes.", run: `journal create ${ORDERS}` },
  { say: "Write a record.", run: `journal write ${ORDERS} hello` },
  { say: "Crash a node. Its votes go to a spare, and in about a minute other nodes run its tasks: each move lights up.", act: () => ({ fault: "kill", node: 2 }), why: all(healthy, can("kill", 2)) },
  { say: "Write again, with one node down.", run: `journal write ${ORDERS} 'one node is down'` },
  { say: "Read the journal.", run: `journal read ${ORDERS}` },
  { say: "Start the node again.", act: () => ({ fault: "start", node: 2 }), why: (view) => (view.nodes.some((node) => node.node === 2 && node.state === "up") ? "Node 2 is up. Skip this step." : can("start", 2)(view)) },
  {
    say: "Crash the controller of the cell. It is the node with ★.",
    act: ({ controllerNode }) => ({ fault: "kill", node: controllerNode }),
    why: all(healthy, can("kill", "controller")),
  },
  { say: "Create a journal. It waits until another node is the controller.", run: "journal create acme/default/bills" },
  {
    say: "Start the old controller again.",
    act: (view) => ({ fault: "start", node: down(view) }),
    why: (view) => (down(view) === null ? "No node is down. Skip this step." : null),
  },
  {
    say: "Destroy the disk of a node. It joins again as a new node.",
    act: () => ({ fault: "wipe", node: 4 }),
    why: all(healthy, can("wipe", 4)),
  },
  { say: "Read the first journal. Every record is there.", run: `journal read ${ORDERS}`, why: healthy },
];

/** The words of a fault, for a button. */
export const FAULTS = { kill: "Kill", start: "Start", wipe: "Wipe disk", cut: "Cut network", heal: "Heal network" };
