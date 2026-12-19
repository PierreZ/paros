# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.3.1] - 2026-12-19

### 📦 Other

- Model many writers in paros-consensus ([#1838](https://github.com/PierreZ/paros/pull/1838))


## [0.3.0] - 2026-12-18

### 🚀 Features

- **consensus**: Batches of client requests, client table and replier replies ([#1789](https://github.com/PierreZ/paros/pull/1789)) ([#1813](https://github.com/PierreZ/paros/pull/1813))
- **consensus**: Compartmentalized grid as the paper builds it ([#1787](https://github.com/PierreZ/paros/pull/1787)) ([#1799](https://github.com/PierreZ/paros/pull/1799))
- Drop the Unproven guard of reconfigure (MMP §4.3) ([#1829](https://github.com/PierreZ/paros/pull/1829))
- **consensus**: Phase 1 bypassing, a leader moves by the next step of its ballot ([#1780](https://github.com/PierreZ/paros/pull/1780)) ([#1814](https://github.com/PierreZ/paros/pull/1814))
- **consensus**: Client readers of Compartmentalized Paxos (#1785, #1790) ([#1815](https://github.com/PierreZ/paros/pull/1815))
- **consensus**: Proxy leaders as Compartmentalized Paxos and frankenpaxos build them ([#1788](https://github.com/PierreZ/paros/pull/1788)) ([#1811](https://github.com/PierreZ/paros/pull/1811))
- Remove the membership probe (#1779 part 1) ([#1810](https://github.com/PierreZ/paros/pull/1810))
- **controller**: The controller orders acceptor configurations ([#1778](https://github.com/PierreZ/paros/pull/1778)) ([#1798](https://github.com/PierreZ/paros/pull/1798))
- **consensus**: A node campaigns with its stored configuration ([#1777](https://github.com/PierreZ/paros/pull/1777)) ([#1797](https://github.com/PierreZ/paros/pull/1797))
- One owner runs the matchmaker handover ([#1768](https://github.com/PierreZ/paros/pull/1768)) ([#1772](https://github.com/PierreZ/paros/pull/1772))
- A probe answer names the retired nodes of its configurations (#1692 follow-up) ([#1759](https://github.com/PierreZ/paros/pull/1759))
- A retirement check asks the whole pool again and learns a later set ([#1734](https://github.com/PierreZ/paros/pull/1734)) ([#1737](https://github.com/PierreZ/paros/pull/1737))
- The beat ack carries the vote watermark, so the leader fills an orphan vote ([#1722](https://github.com/PierreZ/paros/pull/1722))
- **journal**: The journal controller runs the matchmaker handover ([#1769](https://github.com/PierreZ/paros/pull/1769)) ([#1773](https://github.com/PierreZ/paros/pull/1773))

### 🐛 Bug Fixes

- **consensus**: A matchmaker refuses a stored configuration that every GC floor passed ([#1808](https://github.com/PierreZ/paros/pull/1808))
- **consensus**: Skip a registration whose ballot never won, and ask its owner ([#1801](https://github.com/PierreZ/paros/pull/1801))

### 📚 Documentation

- Move the live design to docs/design and check every doc path ([#1807](https://github.com/PierreZ/paros/pull/1807))
- Rewrite the root AGENTS.md from scratch and delete docs/archive ([#1806](https://github.com/PierreZ/paros/pull/1806))

### 🚜 Refactor

- **consensus**: Remove the effective configuration (#1779 part 2) ([#1812](https://github.com/PierreZ/paros/pull/1812))

### 📦 Other

- Journal writes go through batchers and unbatchers as client-table requests (#1792 part 1) ([#1822](https://github.com/PierreZ/paros/pull/1822))
- Four new paper departures and the drift of the paper review ([#1828](https://github.com/PierreZ/paros/pull/1828))
- Remove MatchPurpose::Probe, and call a controller's move only once a quorum of its target answered ([#1826](https://github.com/PierreZ/paros/pull/1826))
- One page for the departures from Compartmentalized Paxos ([#1793](https://github.com/PierreZ/paros/pull/1793)) ([#1825](https://github.com/PierreZ/paros/pull/1825))
- The client is the reader: readers get their own name, the journal handle reads (#1792 part 2) ([#1824](https://github.com/PierreZ/paros/pull/1824))
- GC scenario 3: count acceptor floors, a learn writes no vote ([#1781](https://github.com/PierreZ/paros/pull/1781)) ([#1823](https://github.com/PierreZ/paros/pull/1823))
- Leader recovery reads the floor point, not its replica (#1791 part 3) ([#1821](https://github.com/PierreZ/paros/pull/1821))
- Replicas report a durable chosen index; acceptors raise their floor and drop votes below it (#1791 part 2) ([#1818](https://github.com/PierreZ/paros/pull/1818))
- Carry only completed retirements across a matchmaker handover ([#1820](https://github.com/PierreZ/paros/pull/1820))
- Give each node a learned log apart from its votes (#1791 part 1) ([#1817](https://github.com/PierreZ/paros/pull/1817))
- M3 publishes the successor that the set before recorded ([#1800](https://github.com/PierreZ/paros/pull/1800))
- Truncate names the end its caller saw (#1731 (repeated client call)) ([#1739](https://github.com/PierreZ/paros/pull/1739))
- Heal a stuck retire after a handover: core fix and controller rules ([#1715](https://github.com/PierreZ/paros/pull/1715))
- Limit the size of a journal write and size the frame from it ([#1717](https://github.com/PierreZ/paros/pull/1717))
- Take the matchmaker-loss rules out of the upper crates ([#1761](https://github.com/PierreZ/paros/pull/1761))
- Make the journal survive disk rot ([#1750](https://github.com/PierreZ/paros/pull/1750))
- A member of the leader's configuration can be stranded (rule 2) ([#1742](https://github.com/PierreZ/paros/pull/1742))
- Rule 3b hands the matchmaker set over off a member that never serves it ([#1736](https://github.com/PierreZ/paros/pull/1736)) ([#1743](https://github.com/PierreZ/paros/pull/1743))
- Judge that every change of the journal ends (C1) ([#1735](https://github.com/PierreZ/paros/pull/1735))


## [0.2.0] - 2026-12-11

### 🚀 Features

- **paros-consensus**: Fix the rough edges a new driver meets ([#1645](https://github.com/PierreZ/paros/pull/1645))
- **consensus**: Feedback() on the four deployments (#1564 step 2) ([#1569](https://github.com/PierreZ/paros/pull/1569))
- **authz**: Bring back paros-authz-biscuit without its frontend adapter ([#1396](https://github.com/PierreZ/paros/pull/1396))
- A README, a quick start, four driver examples and doc tests ([#1237](https://github.com/PierreZ/paros/pull/1237))
- The frontend is a role of parosd (#723 (frontend as a parosd role))
- **sandbox**: Run a paros universe in the browser (#518 (Paxos visualization sandbox)) ([#519](https://github.com/PierreZ/paros/pull/519))
- TLS and mutual TLS on every session, parosctl tls, TLS on half the sim seeds ([#509](https://github.com/PierreZ/paros/pull/509))
- **core**: The replica tier, core half (#144 part A) ([#171](https://github.com/PierreZ/paros/pull/171))
- Kill the five survivors of the 2026-12-08 mutants night ([#1687](https://github.com/PierreZ/paros/pull/1687))
- Matchmaker handover: Stop names the target, close at f+1, wiped store boots inactive (#1668, #1669, #1670) ([#1683](https://github.com/PierreZ/paros/pull/1683))
- Kill the five survivors of the weekly mutants run ([#1659](https://github.com/PierreZ/paros/pull/1659))
- **consensus**: The leader of a new set of machines cuts the log ([#1616](https://github.com/PierreZ/paros/pull/1616))
- **consensus**: A replica reads the heals of its segment and stamps its held report ([#1598](https://github.com/PierreZ/paros/pull/1598))
- **consensus**: The leader reads the heals from the chain, and the held tally is versioned ([#1597](https://github.com/PierreZ/paros/pull/1597))
- **consensus**: The healer, the proposer of one heal of a sealed segment ([#1596](https://github.com/PierreZ/paros/pull/1596))
- **matchmaker**: The decree of each heal of a sealed segment ([#1593](https://github.com/PierreZ/paros/pull/1593))
- **segments**: SetReplicas of the open segment (step 5d, D10) ([#1590](https://github.com/PierreZ/paros/pull/1590))
- A lagging replica pulls its segment from a replica peer of its set ([#1584](https://github.com/PierreZ/paros/pull/1584))
- A lagging replica of a released segment stops as trimmed ([#1583](https://github.com/PierreZ/paros/pull/1583))
- Kill the nightly mutant survivors of the segment code, and the two mutants that ran in every second pass ([#1582](https://github.com/PierreZ/paros/pull/1582))
- Drop held records at the acceptors, and a released segment counts as held (segments step 6) ([#1581](https://github.com/PierreZ/paros/pull/1581))
- A walk where journal controllers heal a lost member ([#1578](https://github.com/PierreZ/paros/pull/1578))
- **consensus**: A reconfiguration needs a proven leadership, and a learn closes the round of its slot (#1564 step 5) ([#1575](https://github.com/PierreZ/paros/pull/1575))
- **consensus**: The decided Hold of a held segment (segments step 6) ([#1576](https://github.com/PierreZ/paros/pull/1576))
- **consensus**: The journal controller replaces a silent acceptor (#1564 step 4) ([#1574](https://github.com/PierreZ/paros/pull/1574))
- **consensus**: The journal controller's view and rules 1 to 7 (#1564 step 3) ([#1573](https://github.com/PierreZ/paros/pull/1573))
- **consensus**: The held tally of a sealed segment (segments step 6) ([#1568](https://github.com/PierreZ/paros/pull/1568))
- **consensus**: Count the quorum windows each member missed (#1564 step 1) ([#1567](https://github.com/PierreZ/paros/pull/1567))
- **consensus**: Route each Commit to the replicas of its segment (step 5, routing) ([#1555](https://github.com/PierreZ/paros/pull/1555))
- **consensus**: A replica keeps one segment (step 5, first part) ([#1553](https://github.com/PierreZ/paros/pull/1553))
- **consensus**: The chain of segments at the matchmakers (step 4) ([#1544](https://github.com/PierreZ/paros/pull/1544))
- **consensus**: The Roll cut of segments (step 3b of the segments in the core) ([#1543](https://github.com/PierreZ/paros/pull/1543))
- Consensus, journal: the journal's Phase 1 pages its promises with the core's PromiseTally ([#1512](https://github.com/PierreZ/paros/pull/1512))
- Consensus, journal: the journal's Phase 1 uses the core's P2c merge and CTRL tally ([#1509](https://github.com/PierreZ/paros/pull/1509))
- Count the retained bytes of a node and a replica node ([#1153](https://github.com/PierreZ/paros/pull/1153)) ([#1492](https://github.com/PierreZ/paros/pull/1492))
- One Belief role, one copy of the retained log, and the design of its memory bound (#1101, #1153) ([#1488](https://github.com/PierreZ/paros/pull/1488))
- Core checks (flight token, catch-up bounds, invariants, layer check, assertion density) ([#1482](https://github.com/PierreZ/paros/pull/1482))
- Close the node handler gaps of #902 ([#1401](https://github.com/PierreZ/paros/pull/1401))
- Tighten the driver contract ([#906](https://github.com/PierreZ/paros/pull/906)) ([#1405](https://github.com/PierreZ/paros/pull/1405))
- Seal each row of a full grid in Phase 1 ([#1209](https://github.com/PierreZ/paros/pull/1209)) ([#1400](https://github.com/PierreZ/paros/pull/1400))
- One command per ballot and slot, and the duplicated Relinquish after a restart ([#1292](https://github.com/PierreZ/paros/pull/1292)) ([#1399](https://github.com/PierreZ/paros/pull/1399))
- Kill the matchmaking, GC and collector mutation survivors ([#1282](https://github.com/PierreZ/paros/pull/1282)) ([#1354](https://github.com/PierreZ/paros/pull/1354))
- Kill the proposer, election and Phase-2 mutation survivors ([#1282](https://github.com/PierreZ/paros/pull/1282)) ([#1355](https://github.com/PierreZ/paros/pull/1355))
- Kill the replica, proxy, read, batcher and contract mutation survivors ([#1282](https://github.com/PierreZ/paros/pull/1282)) ([#1357](https://github.com/PierreZ/paros/pull/1357))
- Kill the matchmaker and membership mutation survivors (#1282 group B) ([#1356](https://github.com/PierreZ/paros/pull/1356))
- Kill the group E mutation survivors ([#1282](https://github.com/PierreZ/paros/pull/1282)) ([#1358](https://github.com/PierreZ/paros/pull/1358))
- Keep the handover's decree round on disk ([#1229](https://github.com/PierreZ/paros/pull/1229)) ([#1265](https://github.com/PierreZ/paros/pull/1265))
- Remove the cell (#1264 (remove the cell from paros-consensus)) ([#1268](https://github.com/PierreZ/paros/pull/1268))
- Gate a leaderless read on the reader's promise ([#1228](https://github.com/PierreZ/paros/pull/1228)) ([#1238](https://github.com/PierreZ/paros/pull/1238))
- Reach every core probe in CI, with no GAPS list ([#1239](https://github.com/PierreZ/paros/pull/1239))
- Walk moves for the unreached probes ([#1225](https://github.com/PierreZ/paros/pull/1225)), and a rejoin fix ([#1234](https://github.com/PierreZ/paros/pull/1234))
- Coverage-driven simulation and a gate on every core probe ([#1199](https://github.com/PierreZ/paros/pull/1199)) ([#1226](https://github.com/PierreZ/paros/pull/1226))

### 🐛 Bug Fixes

- **journal**: Give each multi-writer mode a fresh tag ([#1498](https://github.com/PierreZ/paros/pull/1498))
- **controller**: Rule 6 checks again a node checked on an earlier floor ([#1588](https://github.com/PierreZ/paros/pull/1588))
- **consensus**: A compaction below its target keeps the records its retries read ([#1565](https://github.com/PierreZ/paros/pull/1565))
- **consensus**: A learner above the leader by its own unprepared campaign reads ([#890](https://github.com/PierreZ/paros/pull/890)) ([#1398](https://github.com/PierreZ/paros/pull/1398))
- **controller**: A retirement never hides the replacement of a silent member ([#1589](https://github.com/PierreZ/paros/pull/1589)) ([#1635](https://github.com/PierreZ/paros/pull/1635))

### 📚 Documentation

- **consensus**: One example, grow, that grows a journal through every flavor ([#1554](https://github.com/PierreZ/paros/pull/1554))
- **consensus**: A segments example that rolls the log and reads the chain ([#1552](https://github.com/PierreZ/paros/pull/1552))
- **consensus**: Every example drives the public deployments ([#1550](https://github.com/PierreZ/paros/pull/1550))
- Bring the human docs and the architecture up to date (#859, #687, #837, #860) ([#866](https://github.com/PierreZ/paros/pull/866))
- A map for every crate, and the docs name the new paths (#722 (three products))
- **core**: Three runnable teaching examples for the composable roles ([#135](https://github.com/PierreZ/paros/pull/135))
- Add project logo and README quick reference
- **contract**: A Ready batch is atomic ([#1650](https://github.com/PierreZ/paros/pull/1650))

### 🚜 Refactor

- **consensus**: Move the journal controller to paros-controller, remove zones (F1) ([#1622](https://github.com/PierreZ/paros/pull/1622))
- **consensus**: The core names one journal id, no tenant (R5, #1402) ([#1627](https://github.com/PierreZ/paros/pull/1627))
- **consensus**: Remove the cooperative leader handoff (R4) ([#1626](https://github.com/PierreZ/paros/pull/1626))
- **consensus**: Remove the Roll, the chain of segments and the publisher ([#1624](https://github.com/PierreZ/paros/pull/1624))
- **consensus**: Remove the replica of a segment ([#1623](https://github.com/PierreZ/paros/pull/1623))
- Say `survive machines` instead of `failures-per-partition` (#748 (survive)) ([#759](https://github.com/PierreZ/paros/pull/759))
- One crate per layer, grouped under crates/ (#722 (three products))
- Delete the inert wire plumbing, settle the open judgment calls, advance the moonpool pin ([#137](https://github.com/PierreZ/paros/pull/137))
- **consensus**: Narrow the public API (F9) ([#1634](https://github.com/PierreZ/paros/pull/1634))
- **consensus**: One query state and one late-successor fold for node matchmaking (F7) ([#1633](https://github.com/PierreZ/paros/pull/1633))
- **consensus**: Compartments, step F8 of the shrink ([#1632](https://github.com/PierreZ/paros/pull/1632))
- **consensus**: Node kernel, step F4 of the shrink ([#1629](https://github.com/PierreZ/paros/pull/1629))
- **consensus**: The proposer exposes its rounds and its authority, no forwarding layer (F5) ([#1631](https://github.com/PierreZ/paros/pull/1631))
- **consensus**: Matchmaker messages and handover model (F6) ([#1630](https://github.com/PierreZ/paros/pull/1630))
- **consensus**: Remove the move of a segment to a new set of machines (R2a) ([#1620](https://github.com/PierreZ/paros/pull/1620))
- **consensus**: Remove the route of a Commit to the replicas of a segment ([#1613](https://github.com/PierreZ/paros/pull/1613))
- **consensus**: Remove Hold, the held tally, the peer pull and the trimmed stop ([#1612](https://github.com/PierreZ/paros/pull/1612))
- **consensus**: Remove SetReplicas of the open segment ([#1611](https://github.com/PierreZ/paros/pull/1611))
- **consensus**: Remove the heal of a sealed segment ([#1610](https://github.com/PierreZ/paros/pull/1610))
- **consensus**: One matchmaker serves one journal ([#1572](https://github.com/PierreZ/paros/pull/1572))

### 🧪 Testing

- **consensus-sim**: Walk every Paxos flavor with moonpool-walk (#1197 (consensus-sim walks)) ([#1220](https://github.com/PierreZ/paros/pull/1220))
- Sim, parosctl: a second cell mid-run, the operator lane, cross-cell commands (#490 (second cell mid-run), #489 (operator workload)) ([#786](https://github.com/PierreZ/paros/pull/786))
- Batchers and tenant role counts (#145 (batchers), #604 (role counts)) ([#698](https://github.com/PierreZ/paros/pull/698))
- One workload, one audit, everything knobbed — the paros-sim simplification ([#128](https://github.com/PierreZ/paros/pull/128))
- Kill the heal_chosen_prefix survivor and the two slow generations mutants ([#1651](https://github.com/PierreZ/paros/pull/1651))
- **paros-consensus**: Kill the five mutant survivors of the freeze gate ([#1644](https://github.com/PierreZ/paros/pull/1644))
- **consensus**: One shared harness for the node tests (F2) ([#1628](https://github.com/PierreZ/paros/pull/1628))
- **consensus-sim**: Walk the heal of a sealed segment under faults ([#1599](https://github.com/PierreZ/paros/pull/1599))
- **journal-sim**: Check long fold walks live while they run ([#1310](https://github.com/PierreZ/paros/pull/1310)) ([#1369](https://github.com/PierreZ/paros/pull/1369))

### ⚙️ Miscellaneous Tasks

- Remove paros-host, its TLA+ models and its tooling ([#1548](https://github.com/PierreZ/paros/pull/1548))
- Run only the jobs a change can break, in fewer jobs (40-job limit) ([#1462](https://github.com/PierreZ/paros/pull/1462))
- Organize rust crates under crates
- Mutation testing only on the PR's diff of paros-consensus; kill the #1692 survivors ([#1695](https://github.com/PierreZ/paros/pull/1695))
- Run the full mutants per module group, on demand, as the release gate ([#1661](https://github.com/PierreZ/paros/pull/1661))
- Move mutation testing from pull requests to a nightly run ([#1499](https://github.com/PierreZ/paros/pull/1499))

### 📦 Other

- Show the whole beat of a driver, and elect by the clock in stage 1 ([#1696](https://github.com/PierreZ/paros/pull/1696))
- Remove the journal of design A (step 0 of the segments plan) ([#1538](https://github.com/PierreZ/paros/pull/1538))
- Register operations interleave in full_journal ([#1519](https://github.com/PierreZ/paros/pull/1519))
- The journal, live: every role of the journal v1 on six hosts in the page ([#1513](https://github.com/PierreZ/paros/pull/1513))
- Full_journal example, every journal role on six tokio hosts ([#1510](https://github.com/PierreZ/paros/pull/1510))
- A leader binds its ballot, and Phase 1 reads every unretired grid ([#1505](https://github.com/PierreZ/paros/pull/1505))
- Fix the findings of the journal v1 Fable review (items 1 to 4, judges A, B, C, D, F, G) ([#1504](https://github.com/PierreZ/paros/pull/1504))
- Split the generic host of actors out of paros-journal-io ([#1410](https://github.com/PierreZ/paros/pull/1410)), and the model of recorded inputs ([#1413](https://github.com/PierreZ/paros/pull/1413)) ([#1500](https://github.com/PierreZ/paros/pull/1500))
- Journal roles: proxy leader, leaderless reads, trim, and the leader time (#1326, #1299) ([#1485](https://github.com/PierreZ/paros/pull/1485))
- Require examples in composing crates; add examples at each layer ([#1390](https://github.com/PierreZ/paros/pull/1390))
- The journal's IO traits, pure Host and generic driver, #1329 (paros-journal-io) ([#1388](https://github.com/PierreZ/paros/pull/1388))
- Release-plz back on, paros-consensus, paros-journal and paros ready to publish ([#1348](https://github.com/PierreZ/paros/pull/1348))
- The pure journal core, with journal-sim ([#1324](https://github.com/PierreZ/paros/pull/1324)) ([#1347](https://github.com/PierreZ/paros/pull/1347))
- Clean up paros down to its consensus core ([#1194](https://github.com/PierreZ/paros/pull/1194))
- Rework 0.9: delete the tenant move between cells ([#1086](https://github.com/PierreZ/paros/pull/1086)) ([#1169](https://github.com/PierreZ/paros/pull/1169))
- Rework 0.12 + 0.11: delete flexible quorums ([#1156](https://github.com/PierreZ/paros/pull/1156))
- Placement counts a store's disk (#985 (placement counts store disk)) ([#990](https://github.com/PierreZ/paros/pull/990))
- A moved tenant: a moved verdict, and a client that follows it (#785 (moved record)) ([#876](https://github.com/PierreZ/paros/pull/876))
- Move a tenant between cells (#782-#785) ([#862](https://github.com/PierreZ/paros/pull/862))
- Roles, presets, moving rate, init/run/clean/report (#724, #725) ([#868](https://github.com/PierreZ/paros/pull/868))
- Founders are a boot hint; auto F grows; start with one machine (#685 steps 5 to 7) ([#859](https://github.com/PierreZ/paros/pull/859))
- Add --layout colocated|compartmentalized to journal create ([#840](https://github.com/PierreZ/paros/pull/840))
- Transparent logo with a dark-mode variant ([#841](https://github.com/PierreZ/paros/pull/841))
- One Astro site in one style, a landing page that sells parosd ([#810](https://github.com/PierreZ/paros/pull/810)) ([#814](https://github.com/PierreZ/paros/pull/814))
- Place tenants by override, then by bucket (#713 (bucket placement), #672 (cell tag selector)) ([#787](https://github.com/PierreZ/paros/pull/787))
- A universe-level role that redirects to the tenant's cell (#233 (resolver)) ([#776](https://github.com/PierreZ/paros/pull/776))
- Per-journal proxy leaders, batchers and replicas; counts off the format marker ([#764](https://github.com/PierreZ/paros/pull/764))
- Disk full goes read-only, admission control answers busy (#360 (disk full)) ([#683](https://github.com/PierreZ/paros/pull/683))
- Background scrubbing of stored records (#362 (background scrubbing)) ([#631](https://github.com/PierreZ/paros/pull/631))
- Add and remove cells: idle cells, universe add-cell and remove-cell (#232 (multiple cells), part 1) ([#593](https://github.com/PierreZ/paros/pull/593))
- Tenant modes: configure a journal's durability (#214 (tenant modes)) ([#574](https://github.com/PierreZ/paros/pull/574))
- Metrics, probes, usage ([#366](https://github.com/PierreZ/paros/pull/366)) and the bench ([#194](https://github.com/PierreZ/paros/pull/194)) ([#567](https://github.com/PierreZ/paros/pull/567))
- Acceptor partitions and moving a stuck round (#532 (acceptor partitions), #533 (move a stuck round)) ([#562](https://github.com/PierreZ/paros/pull/562))
- Tenant control journal: journal create and delete as real RPCs ([#210](https://github.com/PierreZ/paros/pull/210)) ([#347](https://github.com/PierreZ/paros/pull/347))
- The Zola + Goyo skeleton at web/site/, the book ported, Pages on Zola ([#306](https://github.com/PierreZ/paros/pull/306)) ([#320](https://github.com/PierreZ/paros/pull/320))
- Leader uuid fences the journal; the term never reaches clients ([#241](https://github.com/PierreZ/paros/pull/241)) ([#281](https://github.com/PierreZ/paros/pull/281))
- Meta tenant, fleet operations and no fixed ids ([#229](https://github.com/PierreZ/paros/pull/229)) ([#238](https://github.com/PierreZ/paros/pull/238))
- Fenced Truncate ([#228](https://github.com/PierreZ/paros/pull/228)), the (TenantId, JournalId) frame ([#235](https://github.com/PierreZ/paros/pull/235)), uniform parosd + Compose ([#196](https://github.com/PierreZ/paros/pull/196)) ([#236](https://github.com/PierreZ/paros/pull/236))
- Journal API, no application, many journals per process, sim on JournalStorage (#185, #186, #188, #187) ([#199](https://github.com/PierreZ/paros/pull/199))
- Rounds extracted (#142 rung 0), quorum reads core half ([#143](https://github.com/PierreZ/paros/pull/143)), acceptor grid sim half ([#141](https://github.com/PierreZ/paros/pull/141)) ([#150](https://github.com/PierreZ/paros/pull/150))
- Acceptor grid (core half, #141) and flexible quorums drawn per seed (sim half, #140) ([#149](https://github.com/PierreZ/paros/pull/149))
- Flexible quorums (core half, #140), the chunk-restore seam visited ([#146](https://github.com/PierreZ/paros/pull/146)), the wiped-identity format marker ([#147](https://github.com/PierreZ/paros/pull/147)) ([#148](https://github.com/PierreZ/paros/pull/148))
- Advance moonpool to the single-stream canary and put the campaign under it ([#138](https://github.com/PierreZ/paros/pull/138))
- Instrument every important method; core spans behind a default-on `tracing` feature ([#130](https://github.com/PierreZ/paros/pull/130))
- Fall back from a belief that names a retired node (two-controller livelock) ([#1694](https://github.com/PierreZ/paros/pull/1694))
- Ask no retirement check of a node the operator named (coverage nightly red) ([#1691](https://github.com/PierreZ/paros/pull/1691))
- Count only an echoed floor as a retirement agreement ([#1686](https://github.com/PierreZ/paros/pull/1686)) ([#1690](https://github.com/PierreZ/paros/pull/1690))
- Bump moonpool to 0.9.0 from crates.io ([#1688](https://github.com/PierreZ/paros/pull/1688))
- Remove the rejoin of a retired node and its incarnations (bundle M part 2) ([#1685](https://github.com/PierreZ/paros/pull/1685))
- A refusal counts as no answer; model no rebooking (#1677, bundle M part 1) ([#1684](https://github.com/PierreZ/paros/pull/1684))
- Keep only the full-column grid, move a stalled round in the core, model the reconfigure guards ([#1682](https://github.com/PierreZ/paros/pull/1682))
- Every acceptor answers PreRead, no reply owner, reads/ checks the fill and the expiry ([#1681](https://github.com/PierreZ/paros/pull/1681))
- Count only applied GarbageB acks; keep the floor on the beat (#1666, #1667) ([#1680](https://github.com/PierreZ/paros/pull/1680))
- A held tally that never forgets a report is safe (segments step 6) ([#1570](https://github.com/PierreZ/paros/pull/1570))
- **compartments**: The replicas of a segment (step 5, model) ([#1551](https://github.com/PierreZ/paros/pull/1551))
- Moonpool at 989a5b78, the live check's hand-off survives TLC's progress line ([#1507](https://github.com/PierreZ/paros/pull/1507))
- **paros**: Bump moonpool to ab3d8a8 (journal recovery fix, moonpool #568) ([#1494](https://github.com/PierreZ/paros/pull/1494))
- **deps**: Move every moonpool line to c698161 ([#1490](https://github.com/PierreZ/paros/pull/1490))
- Held answers of a deposed leader, #1232 (held writes) ([#1298](https://github.com/PierreZ/paros/pull/1298))
- Rewire mutation testing on paros-consensus and consensus-sim ([#1250](https://github.com/PierreZ/paros/pull/1250))
- Check the rules that no check tested (#1230, part 1) ([#1252](https://github.com/PierreZ/paros/pull/1252))
- Truncation model, part 3: a reconfiguration onto empty stores ([#1218](https://github.com/PierreZ/paros/pull/1218)) ([#1222](https://github.com/PierreZ/paros/pull/1222))
- Model truncation part 2 in TLA+ (#1216 (truncation model, part 2)) ([#1219](https://github.com/PierreZ/paros/pull/1219))
- Model truncation in TLA+ (#1017 (truncation model)) ([#1214](https://github.com/PierreZ/paros/pull/1214))
- Model the fence of a leaderless read and a rebooted node (#1099 (rework 1.10)) ([#1212](https://github.com/PierreZ/paros/pull/1212))
- Model the proxy leader in TLA+ (#1188 (rework 2.9)) ([#1211](https://github.com/PierreZ/paros/pull/1211))
- Model plain Multi-Paxos (#1185 (rework 1.14)) ([#1204](https://github.com/PierreZ/paros/pull/1204))
- Bump flake and Rust 1.100.0; pass clippy pedantic with no allows ([#1202](https://github.com/PierreZ/paros/pull/1202))
- Model single-decree Paxos (#1186 (rework 1.15)) ([#1201](https://github.com/PierreZ/paros/pull/1201))

