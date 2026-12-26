// What the playground reads from the answers of the cell, and the lines that it
// writes. Nothing here touches the page, so src/lib/playground.test.mjs runs it.
// It holds no rule of paros: `parosctl` says what is healthy, and the engine
// says which fault is possible.

/** `text` as one word of a `parosctl` line. */
export function word(text) {
  return /^[A-Za-z0-9_./:@%+=-]+$/.test(text) ? text : `'${text.replaceAll("'", `'\\''`)}'`;
}

/**
 * What the picture shows after the answer `json` of `status cell`, on top of `last`:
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

/**
 * The journal that the picture shows, after `shown`. It stays. But the first
 * journal of a visitor takes the place of one that paros uses itself, when no click
 * `picked` that one.
 */
export function lookAt(shown, journals, picked = false) {
  const names = journals.map((one) => one.journal);
  if (names.includes(shown) && (picked || !OF_PAROS.test(shown))) return shown;
  return names.find((name) => !OF_PAROS.test(name)) ?? (names.includes(shown) ? shown : names[0] ?? null);
}

/** Whether paros itself uses the journal. */
export const ofParos = (journal) => OF_PAROS.test(journal);

/**
 * The roles of one journal on `node`, from `status journal --json`. A node that is
 * down runs none, and nobody knows the ones of a node that starts or is cut. The
 * journal does not say its roles when nobody knows them.
 */
export function rolesOn(node, journal) {
  if (!journal?.roles) return [];
  const now = { down: "down", starting: "unknown" }[node.state] ?? (node.cut ? "unknown" : null);
  return journal.roles.filter((one) => one.node === node.address).map(({ role, spare, state, grid_row }) => ({
    text: spare ? `spare ${role}` : grid_row === null ? role : `${role}, row ${grid_row}`,
    spare,
    state: now ?? state,
  }));
}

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
  { say: "Five nodes run with empty disks. Form a cell from them.", run: "cell init" },
  { say: "Create a tenant.", run: "tenant create acme" },
  { say: "Create a journal. The picture then shows its roles on the nodes.", run: `journal create ${ORDERS}` },
  { say: "Write a record.", run: `journal write ${ORDERS} hello` },
  { say: "Crash a node.", act: () => ({ fault: "kill", node: 2 }), why: all(healthy, can("kill", 2)) },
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
