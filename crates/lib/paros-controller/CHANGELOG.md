# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).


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

