// The playground's reading of the answers of the cell (public/playground/cell.js).
import { test } from "node:test";
import assert from "node:assert/strict";
import { repoFile } from "./source.mjs";
import { FAULTS, TOUR, board, cameFrom, cameText, listed, moveText, whyMoved, whyText, free, ghosts, keep, mark, stateClass, heard, moves, numberOf, partOf, partsOn, record, rolesOn, shown, time, word } from "../../public/playground/cell.js";

test("a word is quoted when parosctl would cut it", () => {
  assert.equal(word("acme/default/orders"), "acme/default/orders");
  assert.equal(word("one node"), "'one node'");
  assert.equal(word("it's $5"), `'it'\\''s $5'`);
  assert.equal(word(""), "''");
  assert.equal(shown(" tenant list"), "parosctl tenant list");
  assert.equal(shown("parosctl tenant list"), "parosctl tenant list");
  assert.equal(shown("parosctls"), "parosctl parosctls");
});

test("a record that starts with - is no option of parosctl", () => {
  assert.equal(record("-1"), "-- -1");
  assert.equal(record("two words"), "'two words'");
});

test("the picture keeps the last cell while nobody knows it", () => {
  const one = (journal, state = "healthy") => ({ journal, state });
  const cell = { cell: "f4", every_journal_is_known: true, journals: [one("a"), one("b")] };
  const nobody = { cell: null, every_journal_is_known: false, journals: [one("cell-unknown", "unknown")] };
  const error = { error: { code: "cell_no_answer", message: "No node answers" } };
  // Before `cell init`.
  assert.deepEqual(heard(null, nobody), { cell: null, silent: null });
  assert.deepEqual(heard(null, error), { cell: null, silent: null });
  assert.deepEqual(heard(null, cell), { cell, silent: null });
  assert.equal(heard(cell, error).cell, cell);
  assert.equal(heard(cell, error).silent, "No node answers");
  assert.equal(heard(cell, nobody).cell, cell);
  const bare = { cell: "f4", state: "unknown", available: null, issues: [] };
  assert.equal(heard(cell, bare).cell, cell);
  assert.ok(heard(cell, bare).silent);
  assert.ok(heard(cell, nobody).silent);
  const part = heard(cell, { ...cell, every_journal_is_known: false, journals: [one("a", "short")] });
  assert.deepEqual(part.cell.journals, [one("a", "short"), one("b", "unknown")]);
});

test("a node shows its journals by part: the cell, the universe, then each tenant", () => {
  assert.deepEqual(partOf("paros/cell-1f/election"), { title: "Cell", rank: 0, short: "election" });
  assert.deepEqual(partOf("paros/universe/directory"), { title: "Universe", rank: 1, short: "directory" });
  assert.deepEqual(partOf("acme/default/orders"), { title: "Tenant acme", rank: 3, short: "default/orders" });
  const role = (node, role, spare = false) => ({ node, role, spare, state: "up", grid_row: null });
  const answers = new Map([
    ["zeta/default/a", { roles: [role("a", "replica")] }],
    ["acme/default/orders", { roles: [role("a", "batcher"), role("b", "replica")] }],
    ["paros/cell-1/control", { roles: [role("a", "acceptor", true)] }],
    ["paros/cell-1/election", { roles: [role("b", "acceptor")] }],
  ]);
  const parts = partsOn({ address: "a", state: "up" }, answers);
  assert.deepEqual(parts.map((part) => part.title), ["Cell", "Tenant acme", "Tenant zeta"]);
  assert.deepEqual(parts[0].journals.map((one) => `${one.short}: ${one.roles.map((r) => r.text)}`), ["control: spare acceptor"]);
  // A journal with no role on the node is not there.
  assert.deepEqual(partsOn({ address: "c", state: "up" }, answers), []);
});

test("a move is a role that leaves a node and goes to another one", () => {
  const role = (node, role, spare = false) => ({ node, role, spare });
  const before = { journal: "j", roles: [role("a", "acceptor"), role("b", "acceptor", true), role("a", "proxy leader")] };
  const after = { journal: "j", roles: [role("b", "acceptor"), role("a", "acceptor", true), role("c", "proxy leader")] };
  assert.deepEqual(moves(before, after), [
    { journal: "j", seat: "acceptor", left: ["a"], took: ["b"], swap: true },
    { journal: "j", seat: "spare acceptor", left: ["b"], took: ["a"], swap: true },
    { journal: "j", seat: "proxy leader", left: ["a"], took: ["c"] },
  ]);
  assert.deepEqual(moves(after, after), []);
  // The first answer, or one that does not know the roles, moves nothing.
  assert.deepEqual(moves(undefined, after), []);
  assert.deepEqual(moves(before, { journal: "j", roles: null }), []);
});

test("the roles of a node name the grid row and the spares", () => {
  const roles = [
    { node: "a", role: "acceptor", spare: false, state: "up", grid_row: 2 },
    { node: "b", role: "acceptor", spare: true, state: "up", grid_row: null },
    { node: "a", role: "proxy leader", spare: false, state: "down", grid_row: null },
  ];
  const a = { address: "a", state: "up" };
  assert.deepEqual(rolesOn(a, { roles }).map((one) => `${one.text} ${one.state}`), ["acceptor, row 2 up", "proxy leader down"]);
  assert.deepEqual(rolesOn({ address: "b", state: "down" }, { roles }).map((one) => `${one.text} ${one.state}`), ["spare acceptor down"]);
  for (const node of [{ address: "b", state: "starting" }, { address: "b", state: "up", cut: true }]) {
    assert.equal(rolesOn(node, { roles })[0].state, "unknown");
  }
  assert.deepEqual(rolesOn(a, null), []);
  // No node could say the roles.
  assert.deepEqual(rolesOn(a, { roles: null }), []);
  assert.equal(numberOf("x", [{ address: "x", node: 3 }]), 3);
  assert.equal(numberOf("y", []), null);
});

test("a new name is one that nothing has, and a time is short", () => {
  assert.equal(free(["orders", "bills"], ["orders"]), "bills");
  assert.equal(free(["orders", "bills"], ["orders", "bills", "bills2"]), "bills3");
  assert.equal(time(1234), "1.2 s");
  assert.equal(time(61_000), "1 min 01 s");
});

test("the tour runs the commands of docs/demo.md, and its faults are those of the engine", () => {
  const demo = repoFile("docs/demo.md");
  const commands = TOUR.filter((step) => step.run);
  assert.ok(commands.length > 5);
  for (const { run } of commands) {
    // The record that a write takes is free.
    const command = shown(run).split(" ").slice(0, 4).join(" ");
    assert.ok(demo.includes(command), command);
  }
  const engine = repoFile("crates/support/paros-wasm/src/cell.rs");
  const faults = /pub enum Fault \{([\s\S]*?)\n\}/.exec(engine)[1].match(/^ {4}[A-Z]\w*(?=,)/gm).map((one) => one.trim().toLowerCase());
  assert.deepEqual(Object.keys(FAULTS).sort(), faults.sort());
});

test("a fault of the tour waits for a healthy cell and for the engine", () => {
  const kill = TOUR.find((step) => step.act);
  const act = { fault: "kill", node: 2 };
  const view = { cell: { state: "healthy" }, acts: [act], nodes: [], controllerNode: null };
  assert.equal(kill.why(view), null);
  assert.deepEqual(kill.act(view), act);
  assert.match(kill.why({ ...view, cell: { state: "healing" } }), /healthy/);
  assert.match(kill.why({ ...view, cell: null }), /healthy/);
  assert.match(kill.why({ ...view, old: true }), /healthy/);
  assert.match(kill.why({ ...view, silent: "no answer" }), /healthy/);
  assert.match(kill.why({ ...view, acts: [] }), /node/);
  // A visitor who skipped the crash finds the node up.
  const start = TOUR.find((step) => step.act?.(view).fault === "start");
  assert.match(start.why({ ...view, nodes: [{ node: 2, state: "up" }] }), /Skip/);
  assert.equal(start.why({ ...view, acts: [{ fault: "start", node: 2 }], nodes: [{ node: 2, state: "down" }] }), null);
});

test("the board has a row for each kind of role of a journal, and a place for each node", () => {
  const nodes = [{ node: 1, address: "a", state: "up" }, { node: 2, address: "b", state: "down" }];
  const roles = [
    { role: "acceptor", node: "a", spare: false, state: "up", grid_row: 1, log_percent: null },
    { role: "acceptor", node: "b", spare: true, state: "up", grid_row: null, log_percent: null },
    { role: "replica", node: "b", spare: false, state: "up", grid_row: null, log_percent: 100 },
  ];
  const answers = new Map([["acme/default/orders", { journal: "acme/default/orders", state: "healthy", roles }], ["paros/cell-1/control", { roles: null }]]);
  const [block, ...rest] = board(nodes, answers);
  assert.deepEqual(rest, []);
  assert.equal(block.part, "Tenant acme");
  assert.equal(block.short, "default/orders");
  // The kinds come in the order of the path of a write.
  assert.deepEqual(block.rows.map((row) => row.kind), ["acceptor", "replica"]);
  const [acceptor, replica] = block.rows;
  assert.deepEqual(acceptor.places.map((place) => place && `${place.mark} ${place.state}`), ["r1 up", "○ down"]);
  assert.deepEqual(replica.places.map((place) => place && place.mark), [null, "100%"]);
  assert.deepEqual(acceptor.places[1].seats, ["spare acceptor"]);
  assert.equal(mark({ role: "batcher", spare: false }), "●");
  // A member and a spare of one kind on one node share a place, with both marks.
  const both = board([nodes[0]], new Map([["j", { journal: "j", roles: [roles[0], { ...roles[1], node: "a" }] }]]));
  assert.deepEqual(both[0].rows[0].places.map((place) => [place.mark, place.spare]), [["r1 ○", false]]);
});

test("a place that a role left says where it went, from its newest move", () => {
  const nodes = [{ node: 1, address: "a" }, { node: 2, address: "b" }, { node: 3, address: "c" }];
  // The newest move comes first.
  const moved = [
    { at: 9_000, journal: "j", seat: "proxy leader", left: ["a"], took: ["c"] },
    { at: 8_000, journal: "j", seat: "proxy leader", left: ["a"], took: ["b"] },
    { at: 8_000, journal: "j", seat: "spare acceptor", left: ["b"], took: [] },
    { at: 1_000, journal: "j", seat: "replica", left: ["c"], took: ["a"] },
  ];
  const gone = ghosts(moved, 10_000, 5_000, nodes);
  assert.equal(gone.get("j|proxy leader|a"), "→3");
  // A spare seat is a place of its kind; a role that goes to no node is gone.
  assert.equal(gone.get("j|acceptor|b"), "→ gone");
  // A move older than the window leaves no mark.
  assert.equal(gone.has("j|replica|c"), false);
  assert.equal(cameFrom(moved, "j", "proxy leader", "c").at, 9_000);
  assert.equal(cameFrom(moved, "j", "proxy leader", "b").at, 8_000);
  assert.equal(cameFrom(moved, "j", "replica", "b"), undefined);
  // "Last moves" keeps the newest two here, and the board each move of the window.
  assert.deepEqual(keep(moved, 10_000, 2, 5_000).map((one) => one.at), [9_000, 8_000, 8_000]);
  assert.equal(stateClass("lost its store"), "lost-its-store");
});

test("a member and its spare that change nodes are one swap", () => {
  const before = { journal: "j", roles: [{ role: "matchmaker", node: "n2", spare: false }, { role: "matchmaker", node: "n3", spare: true }] };
  const after = { journal: "j", roles: [{ role: "matchmaker", node: "n3", spare: false }, { role: "matchmaker", node: "n2", spare: true }] };
  const moved = moves(before, after);
  assert.deepEqual(moved.map((one) => [one.seat, one.swap]), [["matchmaker", true], ["spare matchmaker", true]]);
  const other = { journal: "j", roles: [{ role: "matchmaker", node: "n3", spare: false }, { role: "matchmaker", node: "n4", spare: true }] };
  assert.ok(moves(before, other).every((one) => !one.swap), "a spare that goes to a third node is no swap");
});

test("a move says why the cell decided it", () => {
  const where = (nodes) => nodes.map((n) => `node ${n}`).join(", ");
  const decided = (reason, from, to) => ({ what: "role_moved", reason, journal: "j", role: "batcher", from, to });
  const decisions = [{ what: "node_joined", node: "4" }, decided("node_lost", "3", "4"), decided("even_out", "4", "3"), decided("even_out", "1", "5")];
  const one = { journal: "j", seat: "batcher", left: ["3"], took: ["4"] };
  const why = (move, all = decisions) => whyText(whyMoved(move, all), where);
  assert.equal(why(one), "because node 3 was lost");
  assert.equal(why({ ...one, left: ["4", "1"], took: ["3", "5"] }), "to even out the nodes");
  // A decision that brought another batcher to the same node is of another move.
  assert.equal(why(one, [...decisions, decided("even_out", "5", "4")]), "because node 3 was lost");
  assert.equal(why(one, [decided("node_lost", "5", "4")]), "");
  // Two nodes that are lost at once are one line.
  assert.equal(why({ ...one, left: ["3", "6"], took: ["4", "5"] }, [decided("node_lost", "3", "4"), decided("node_lost", "6", "5")]), "because node 3, node 6 were lost");
  // The new spare is there for a member, so no spare left the lost node.
  assert.equal(why({ ...one, seat: "spare acceptor", left: [] }, [{ ...decided("node_lost", "3", "4"), role: "spare acceptor" }]), "because node 3 was lost");
  // A node that lost its disk gets its spare again: the older heal is not the reason.
  const spare = { ...one, seat: "spare acceptor", left: [] };
  const healed = { ...decided("node_lost", "3", "4"), role: "spare acceptor" };
  const back = { what: "roles_given_back", journal: "j", node: "4", roles: ["batcher", "spare acceptor"] };
  assert.equal(why(spare, [healed, back]), "because node 4 lost its disk");
  assert.equal(why(spare, [back, healed]), "because node 3 was lost");
  // A journal with no name in the answer: the page asks again.
  assert.equal(whyMoved(one, [{ ...decided("node_lost", "3", "4"), journal: null }]), undefined);
  assert.equal(whyMoved(one, []), null);
  // Two reasons in one line are no reason, and so is a move that the cell did not decide.
  assert.equal(why({ ...spare, took: ["4", "5"] }, [back, { ...healed, to: "5" }]), "");
  assert.equal(why({ ...one, journal: "k" }), "");
  assert.equal(why({ ...one, swap: true }), "");
  assert.equal(why({ ...one, took: [] }), "");
});

test("a swap is one line of Last moves, with true words, and the panel says it", () => {
  const where = (nodes) => nodes.map((n) => `node ${n}`).join(", ");
  const member = { at: 1, journal: "j", seat: "matchmaker", left: ["2"], took: ["3"], swap: true };
  const spare = { at: 1, journal: "j", seat: "spare matchmaker", left: ["3"], took: ["2"], swap: true };
  const plain = { at: 0, journal: "j", seat: "proxy leader", left: ["2"], took: ["4"] };
  assert.deepEqual(listed([member, spare, plain], 6), [member, plain]);
  assert.equal(moveText(member, where), "matchmaker and its spare swap seats: the matchmaker goes from node 2 to node 3, and node 2 keeps a spare matchmaker");
  assert.equal(moveText(plain, where), "proxy leader, node 2 → node 4");
  assert.equal(cameText(spare, where, "4.0 s"), "spare since its swap with node 3, at 4.0 s");
  assert.equal(cameText(member, where, "4.0 s"), "came from node 2, at 4.0 s");
  assert.equal(cameText(undefined, where, ""), "");
  // Two members of one kind that swap in one answer are one swap too.
  const before = { journal: "j", roles: [["a", false], ["b", false], ["c", true], ["d", true]].map(([node, s]) => ({ role: "acceptor", node, spare: s })) };
  const after = { journal: "j", roles: [["c", false], ["d", false], ["a", true], ["b", true]].map(([node, s]) => ({ role: "acceptor", node, spare: s })) };
  assert.ok(moves(before, after).every((one) => one.swap));
});
