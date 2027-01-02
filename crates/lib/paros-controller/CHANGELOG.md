# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.4.0] - 2027-01-02

### 🚀 Features

- A working matchmaker leaves a journal ([#2451](https://github.com/PierreZ/paros/pull/2451)) ([#2476](https://github.com/PierreZ/paros/pull/2476))
- An acceptor that works can leave a journal ([#2450](https://github.com/PierreZ/paros/pull/2450)) ([#2468](https://github.com/PierreZ/paros/pull/2468))
- **parosctl**: Say what each controller of a journal waits for ([#2264](https://github.com/PierreZ/paros/pull/2264)) ([#2312](https://github.com/PierreZ/paros/pull/2312))
- **paros-consensus**: Only the journal controller heals a retired configuration (#1875 step 2) ([#2199](https://github.com/PierreZ/paros/pull/2199))
- **paros-controller**: The journal controller gives a blocked node a registered configuration (#1875 step 1) ([#2150](https://github.com/PierreZ/paros/pull/2150))
- The leader feedback reports one page of prior configurations (#1873 PR 1) ([#2066](https://github.com/PierreZ/paros/pull/2066))

### 🐛 Bug Fixes

- **paros-controller**: Rule 1b adopts a registration that a Phase-1 quorum can win ([#2424](https://github.com/PierreZ/paros/pull/2424)) ([#2427](https://github.com/PierreZ/paros/pull/2427))
- **controller**: A chosen matchmaker set heals when each frozen member knows it ([#2346](https://github.com/PierreZ/paros/pull/2346))
- **paros-controller**: Replace a stuck matchmaker with no leader too ([#2108](https://github.com/PierreZ/paros/pull/2108))
- **paros-controller**: Rule 12 keeps the f of the configuration it heals ([#1967](https://github.com/PierreZ/paros/pull/1967))

### 📚 Documentation

- Agent files keep the rules and leave the code tour to the module docs ([#1920](https://github.com/PierreZ/paros/pull/1920))

### 📦 Other

- Paros-controller, journal-sim: replace a lost matchmaker under a campaign, and the strike that found it (#2222, #2104) ([#2224](https://github.com/PierreZ/paros/pull/2224))
- The controller gives the seats of lost machines (#1912, part 3) ([#2146](https://github.com/PierreZ/paros/pull/2146))
- The controller replaces every silent member of a grid in one move (#1868 step 2) ([#2004](https://github.com/PierreZ/paros/pull/2004))
- The journal controller heals when its view turns, and never picks a lost matchmaker ([#2002](https://github.com/PierreZ/paros/pull/2002))
- The f of a configuration follows its size ([#1997](https://github.com/PierreZ/paros/pull/1997))
- A task that knows only lost nodes finds the live ones through the matchmakers ([#1916](https://github.com/PierreZ/paros/pull/1916))
- Rule 2 holds its step-down while no campaign can win; announcements reach each leader ([#1908](https://github.com/PierreZ/paros/pull/1908))
- Rule 2 steps the leader down past a registration above it ([#1891](https://github.com/PierreZ/paros/pull/1891))
- Strict settle rule 5: red on any wiped member, kept by a node pool ([#1858](https://github.com/PierreZ/paros/pull/1858))
- Replace the hand TLA+ with Specular, on demand ([#1861](https://github.com/PierreZ/paros/pull/1861))
- A spare that only a campaign that lost named stays a spare ([#1718](https://github.com/PierreZ/paros/pull/1718)) ([#1855](https://github.com/PierreZ/paros/pull/1855))
- Let a later owner bootstrap a chosen matchmaker set again ([#1847](https://github.com/PierreZ/paros/pull/1847))
- A lost node answers that it is lost; settle holds the matchmaker set ([#1850](https://github.com/PierreZ/paros/pull/1850))


## [0.3.0] - 2026-12-18

### 🚀 Features

- **consensus**: Phase 1 bypassing, a leader moves by the next step of its ballot ([#1780](https://github.com/PierreZ/paros/pull/1780)) ([#1814](https://github.com/PierreZ/paros/pull/1814))
- **consensus**: Proxy leaders as Compartmentalized Paxos and frankenpaxos build them ([#1788](https://github.com/PierreZ/paros/pull/1788)) ([#1811](https://github.com/PierreZ/paros/pull/1811))
- **consensus**: Compartmentalized grid as the paper builds it ([#1787](https://github.com/PierreZ/paros/pull/1787)) ([#1799](https://github.com/PierreZ/paros/pull/1799))
- **controller**: The controller orders acceptor configurations ([#1778](https://github.com/PierreZ/paros/pull/1778)) ([#1798](https://github.com/PierreZ/paros/pull/1798))
- **journal**: The journal controller runs the matchmaker handover ([#1769](https://github.com/PierreZ/paros/pull/1769)) ([#1773](https://github.com/PierreZ/paros/pull/1773))
- One owner runs the matchmaker handover ([#1768](https://github.com/PierreZ/paros/pull/1768)) ([#1772](https://github.com/PierreZ/paros/pull/1772))

### 📚 Documentation

- Move the live design to docs/design and check every doc path ([#1807](https://github.com/PierreZ/paros/pull/1807))

### 🚜 Refactor

- **consensus**: Remove the effective configuration (#1779 part 2) ([#1812](https://github.com/PierreZ/paros/pull/1812))

### 📦 Other

- M3 publishes the successor that the set before recorded ([#1800](https://github.com/PierreZ/paros/pull/1800))
- Take the matchmaker-loss rules out of the upper crates ([#1761](https://github.com/PierreZ/paros/pull/1761))
- Make the journal survive disk rot ([#1750](https://github.com/PierreZ/paros/pull/1750))
- A member of the leader's configuration can be stranded (rule 2) ([#1742](https://github.com/PierreZ/paros/pull/1742))
- Rule 3b hands the matchmaker set over off a member that never serves it ([#1736](https://github.com/PierreZ/paros/pull/1736)) ([#1743](https://github.com/PierreZ/paros/pull/1743))
- Judge that every change of the journal ends (C1) ([#1735](https://github.com/PierreZ/paros/pull/1735))
- Heal a stuck retire after a handover: core fix and controller rules ([#1715](https://github.com/PierreZ/paros/pull/1715))


## [0.2.0] - 2026-12-11

### 🚀 Features

- **paros-consensus**: Fix the rough edges a new driver meets ([#1645](https://github.com/PierreZ/paros/pull/1645))

### 🐛 Bug Fixes

- **controller**: A retirement never hides the replacement of a silent member ([#1589](https://github.com/PierreZ/paros/pull/1589)) ([#1635](https://github.com/PierreZ/paros/pull/1635))

### 🚜 Refactor

- **consensus**: Move the journal controller to paros-controller, remove zones (F1) ([#1622](https://github.com/PierreZ/paros/pull/1622))

### 📦 Other

- Remove the rejoin of a retired node and its incarnations (bundle M part 2) ([#1685](https://github.com/PierreZ/paros/pull/1685))
- Keep only the full-column grid, move a stalled round in the core, model the reconfigure guards ([#1682](https://github.com/PierreZ/paros/pull/1682))

